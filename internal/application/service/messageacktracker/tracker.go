// Package messageacktracker is the application-layer implementation
// of directmessage.MessageAckTracker. The tracker manages distributed
// first-ack idempotency markers via the application Cache port.
//
// MODEL: one Redis HASH per (ackType, chat, user) —
// keys.MessageAckHash = "<prefix>Ack:{chatId:userId}" — with one FIELD
// per messageId. Claiming first-ack for a message is HSETNX on its
// field (1 = first, 0 = duplicate); the freshly-inserted fields get a
// per-field TTL via HEXPIRE (Redis 7.4+) so the hash self-trims and
// never grows unbounded. A whole batch is one atomic Lua round-trip
// (markFirstBatchScript) against exactly ONE key.
//
// MarkFirstBatch is the single source of truth; MarkFirst is its
// one-element special case (so single-message and batch acks for the
// same message dedup against each other on the SAME hash key — no
// surviving flat-key path).
//
// Onion: depends on the application Cache port and the domain
// key/AckType definitions. No infrastructure imports — the underlying
// Redis driver lives behind port.Cache and never crosses this
// boundary.
//
// One service, parameterized by AckType, serves BOTH AckTypeDelivered
// and AckTypeSeen — the future/sibling SEEN handler reuses this exact
// service with the AckTypeSeen constant; no new tracker is needed.
package messageacktracker

import (
	"context"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// markFirstBatchScript atomically claims first-ack status for a batch
// of fields on one hash, returning a per-field 1/0 mask aligned with
// ARGV[2..]. TTL (ARGV[1], seconds) is applied via HEXPIRE ONLY to
// freshly-inserted fields, so a duplicate ack never refreshes the
// idempotency window. One round-trip, atomic, single slot.
//
//	KEYS[1]   = <ackType>Ack:{chatId:userId}
//	ARGV[1]   = ttl_seconds
//	ARGV[2..] = messageIds (order significant; mask is index-aligned)
const markFirstBatchScript = `
local key   = KEYS[1]
local ttl   = tonumber(ARGV[1])
local out   = {}
local fresh = {}
for i = 2, #ARGV do
  local isNew = redis.call('HSETNX', key, ARGV[i], '1')
  out[#out + 1] = isNew
  if isNew == 1 then
    fresh[#fresh + 1] = ARGV[i]
  end
end
if #fresh > 0 then
  redis.call('HEXPIRE', key, ttl, 'FIELDS', #fresh, unpack(fresh))
end
return out`

// ackMarkerTTL is the idempotency window for first-delivery markers.
//
// 2 days is well beyond typical client retry windows (clients
// reconnect, replay queued acks, etc.) but bounded enough that
// Redis-side key accumulation stays manageable. If a re-delivery
// happens AFTER this window (rare; would require both client and
// server outages exceeding 48h), the second ack is treated as
// "first" again — producing one duplicate confirm broadcast.
// Handled idempotently downstream (clients dedup by message-id).
//
// Configurable as a const — promoted to env if product wants per-
// environment tuning.
const ackMarkerTTL = 2 * 24 * time.Hour

// Service is the canonical MessageAckTracker. Stateless beyond the
// injected dependencies; safe for concurrent use across goroutines.
type Service struct {
	cache port.Cache
}

// NewService wires the tracker from its single dependency. The
// key builder lives in the keys package and is imported directly
// (same convention as other services that reach into the key
// namer).
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// MarkFirst implements directmessage.MessageAckTracker.MarkFirst.
//
// One-element special case of MarkFirstBatch: it routes through the
// SAME hash key (keys.MessageAckHash) so a single-message ack and a
// batch ack for the same message dedup against each other. The
// atomicity (HSETNX on the field) is the entire correctness story —
// concurrent callers cannot both win "first".
//
// Empty inputs: defensive fast-fail with an internal error. The
// validator should have rejected such inputs upstream; reaching here
// with an empty field means a code-path bug.
func (s *Service) MarkFirst(
	ctx context.Context,
	ackType directmessage.AckType,
	chatID, messageID, userID string,
) (bool, error) {
	if chatID == "" || messageID == "" || userID == "" {
		return false, fmt.Errorf("ack-tracker: empty identifiers (chat=%q message=%q user=%q)",
			chatID, messageID, userID)
	}

	mask, err := s.MarkFirstBatch(ctx, ackType, chatID, userID, []string{messageID})
	if err != nil {
		return false, err
	}
	if len(mask) != 1 {
		// Defensive: the script returns one flag per input field.
		return false, fmt.Errorf("ack-tracker: mark-first expected 1 flag, got %d", len(mask))
	}
	return mask[0], nil
}

// MarkFirstBatch implements directmessage.MessageAckTracker.MarkFirstBatch.
//
// One atomic Redis round-trip (markFirstBatchScript) against the single
// per-(ackType, chat, user) hash key: HSETNX per messageId field, then
// HEXPIRE the freshly-inserted fields with the idempotency TTL. The
// returned mask is index-aligned with messageIDs (true = first ack).
//
// CRITICAL: do not split the check and the mark. HSETNX inside the Lua
// script is the atomic claim — two devices racing a non-atomic check
// could both observe "absent" and both run first-ack side effects,
// producing duplicate confirm broadcasts.
//
// Empty messageIDs is a no-op: (nil, nil) without touching Redis.
// Empty chatID/userID is a defensive internal error (an empty hash-tag
// segment would alias unrelated tuples onto one key).
func (s *Service) MarkFirstBatch(
	ctx context.Context,
	ackType directmessage.AckType,
	chatID, userID string,
	messageIDs []string,
) ([]bool, error) {
	if len(messageIDs) == 0 {
		return nil, nil
	}
	if chatID == "" || userID == "" {
		return nil, fmt.Errorf("ack-tracker: empty identifiers (chat=%q user=%q)", chatID, userID)
	}

	key := keys.MessageAckHash(ackType, chatID, userID)

	// ARGV[1] = ttl seconds; ARGV[2..] = messageIds (order preserved —
	// the mask is positional, so we pass the slice exactly as received).
	argv := make([]any, 0, len(messageIDs)+1)
	argv = append(argv, int(ackMarkerTTL.Seconds()))
	for _, m := range messageIDs {
		argv = append(argv, m)
	}

	flags, err := s.cache.EvalInt64s(ctx, markFirstBatchScript, []string{key}, argv)
	if err != nil {
		return nil, fmt.Errorf("ack-tracker: mark-first-batch: %w", err)
	}
	if len(flags) != len(messageIDs) {
		return nil, fmt.Errorf("ack-tracker: mark-first-batch flag count %d != input %d",
			len(flags), len(messageIDs))
	}

	mask := make([]bool, len(flags))
	for i, f := range flags {
		mask[i] = f == 1
	}
	return mask, nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.MessageAckTracker = (*Service)(nil)
