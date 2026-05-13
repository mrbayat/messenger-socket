// Package chatunread is the application-layer service that maintains
// per-(chat, user) unread message counters in Redis. The hot path —
// IncrementUnread on every inbound message — uses a single pipelined
// round-trip regardless of how many users in the chat the message
// fans out to.
//
// Onion: depends on the application Cache port and on chat-domain
// errors only. The Redis driver and pipeline primitives live behind
// the cache adapter and never cross this boundary. The pipelining
// itself is provided by port.Cache.IncrBatch (which is documented
// as "MUST NOT issue one round-trip per key") — this service simply
// builds the per-recipient key list and delegates one call.
package chatunread

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
)

// resetValue is the bytes written by ResetUnread. Pre-computed so the
// hot path doesn't allocate.
var resetValue = []byte("0")

// ChatUnreadService is the reusable surface for unread-counter
// management. The interface exists so future consumers depend on the
// abstraction (and so a stub can be injected in tests once those
// land).
type ChatUnreadService interface {
	// IncrementUnread increments the unread counter by one for each
	// user in userIDs, scoped to chatID. Used on message send to
	// mark the new message as unread for every chat member except
	// the sender.
	//
	// Contract: the CALLER excludes the sender from userIDs. The
	// service does NOT inspect userIDs for the sender — passing the
	// sender's id in would silently increment their own unread
	// counter for their own message, a common bug. Filtering is the
	// caller's job and is documented on every call site.
	//
	// Parameter dimensions are explicit: ONE chat, MANY users —
	// matching the messaging hot-path shape (one inbound message
	// fans out to every chat member). Reversed-dimension calls
	// ("one user, many chats") indicate a producer-side bug and
	// should be split into per-chat calls at the call site.
	//
	// No-op (returns nil) when userIDs is empty. Empty chatID is a
	// programming error and returns ErrEmptyChatID. Individual
	// empty userID entries in the slice are skipped defensively
	// (not errored) — a single malformed entry from upstream must
	// not drop the whole batch.
	//
	// One Redis round-trip via the pipelined port.Cache.IncrBatch.
	IncrementUnread(ctx context.Context, chatID string, userIDs []string) error

	ResetUnread(ctx context.Context, userID, chatID string) error
}

// Service is the canonical implementation. Stateless beyond the
// injected cache port — concurrent callers are independent.
type Service struct {
	cache port.Cache
}

// NewService wires the service from its single dependency.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// IncrementUnread implements ChatUnreadService.IncrementUnread.
// See the interface doc for the full contract; the implementation
// notes here cover the loop shape.
//
// Validation runs in a single pass that also pre-computes the keys.
// The output slice is pre-sized to len(userIDs) (worst case — every
// userID is non-empty) and only appended to for valid entries; the
// resulting slice may be shorter when defensive-skip drops empty
// entries. Pre-sizing avoids growth allocations on the happy path.
//
// Empty chatID errors out before any pipeline work (programming
// bug). Empty userIDs returns nil without contacting Redis. An
// individual empty userID is skipped (continue) rather than
// erroring the whole batch.
//
// Pipelining is delegated to port.Cache.IncrBatch — one Redis
// round-trip regardless of how many users are in userIDs.
func (s *Service) IncrementUnread(ctx context.Context, chatID string, userIDs []string) error {
	if chatID == "" {
		return chat.ErrEmptyChatID
	}
	if len(userIDs) == 0 {
		return nil
	}

	cacheKeys := make([]string, 0, len(userIDs))
	for _, userID := range userIDs {
		if userID == "" {
			// Defensive: skip rather than error. A single malformed
			// upstream entry must not drop every other user's
			// increment.
			continue
		}
		cacheKeys = append(cacheKeys, keys.ChatUnread(chatID, userID))
	}
	if len(cacheKeys) == 0 {
		// All userIDs were empty — same as empty input, no-op.
		return nil
	}
	return s.cache.IncrBatch(ctx, cacheKeys)
}

// ResetUnread sets the per-(chat, user) unread counter to 0. Uses SET
// (not DEL) deliberately: the contract is "the counter is at 0", so a
// subsequent GET returns "0" — DEL would return nil and break readers
// that expect the key to exist. ttl=0 means "no expiry" — counters
// are persistent.
func (s *Service) ResetUnread(ctx context.Context, userID, chatID string) error {
	if userID == "" {
		return chat.ErrEmptyUserID
	}
	if chatID == "" {
		return chat.ErrEmptyChatID
	}
	return s.cache.Set(ctx, keys.ChatUnread(chatID, userID), resetValue, 0)
}
