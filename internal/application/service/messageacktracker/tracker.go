// Package messageacktracker is the application-layer implementation
// of directmessage.MessageAckTracker. The tracker manages
// distributed first-delivery idempotency markers via the application
// Cache port — specifically the SetNX primitive (Redis SET NX EX),
// which is the SINGLE atomic operation that combines "is this the
// first claim?" with "stake the claim, with a TTL."
//
// Onion: depends on the application Cache port and the domain
// key/AckType definitions. No infrastructure imports — the
// underlying Redis driver lives behind port.Cache and never crosses
// this boundary.
//
// One service, parameterized by AckType, serves BOTH AckTypeDelivered
// (wired today) and AckTypeSeen (future). The future SEEN handler
// reuses this exact service with the AckTypeSeen constant; no new
// tracker is needed.
package messageacktracker

import (
	"context"
	"fmt"
	"time"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// ackMarkerTTL is the idempotency window for first-delivery markers.
//
// 2 days is well beyond typical client retry windows (clients
// reconnect, replay queued acks, etc.) but bounded enough that
// Redis-side key accumulation stays manageable. If a re-delivery
// happens AFTER this window (rare; would require both client and
// server outages exceeding 48h), the second ack is treated as
// "first" again — producing one duplicate confirm broadcast and one
// duplicate outbox row. Both are handled idempotently downstream
// (Kafka consumer dedups by message-id; clients dedup the broadcast
// by message-id).
//
// Configurable as a const — promoted to env if product wants per-
// environment tuning.
const ackMarkerTTL = 2 * 24 * time.Hour

// markerValue is the bytes we store under the marker key. The Redis
// SET NX EX primitive requires SOME value; "1" is the conventional
// placeholder. The value itself is never read by callers — they
// only branch on whether SetNX returned "key created" or "key
// already existed."
var markerValue = []byte("1")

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
// One Redis round-trip: the underlying SET key value NX EX ttl
// atomically checks for the marker's absence, writes it with a TTL
// if absent, and returns whether the write happened. Both branches
// (first / duplicate) are correct under arbitrary concurrent
// callers — the atomicity is the entire correctness story.
//
// CRITICAL: this method MUST NOT be split into a separate "check"
// + "mark" pair. Two devices racing through a non-atomic check
// could both observe "no marker" and both run first-delivery side
// effects, producing duplicate confirm broadcasts and duplicate
// outbox rows. The atomic SetNX inside port.Cache is what makes
// the idempotency correct.
//
// Empty inputs: defensive fast-fail with an internal error. The
// validator should have rejected such inputs upstream; reaching
// here with an empty field means a code-path bug, and computing a
// key with embedded empty segments would produce a marker that
// collides for every later request with the same missing segment.
func (s *Service) MarkFirst(
	ctx context.Context,
	ackType directmessage.AckType,
	chatID, messageID, userID string,
) (bool, error) {
	if chatID == "" || messageID == "" || userID == "" {
		return false, fmt.Errorf("ack-tracker: empty identifiers (chat=%q message=%q user=%q)",
			chatID, messageID, userID)
	}

	key := keys.MessageAckMarker(ackType, chatID, messageID, userID)
	created, err := s.cache.SetNX(ctx, key, markerValue, ackMarkerTTL)
	if err != nil {
		return false, fmt.Errorf("ack-tracker: set-nx-ex: %w", err)
	}
	return created, nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.MessageAckTracker = (*Service)(nil)
