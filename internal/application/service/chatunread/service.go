// Package chatunread is the application-layer service that maintains
// per-(chat, user) unread message counters in Redis. The hot path —
// IncrementUnread on every inbound message — uses a single pipelined
// round-trip regardless of how many chats the message fans out to.
//
// Onion: depends on the application Cache port and on chat-domain
// errors only. The Redis driver and pipeline primitives live behind
// the cache adapter and never cross this boundary.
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
	IncrementUnread(ctx context.Context, userID string, chatIDs []string) error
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

// IncrementUnread increments the unread counter for every (chatID,
// userID) pair in a single Redis pipeline round-trip.
//
// Validation runs in a single pass that also pre-computes the keys
// into a slice sized exactly to len(chatIDs) — no growth allocations.
// An invalid chatID short-circuits before any pipeline command is
// queued, so partial increments cannot happen.
//
// Empty chatIDs returns nil without contacting Redis (no-op).
func (s *Service) IncrementUnread(ctx context.Context, userID string, chatIDs []string) error {
	if userID == "" {
		return chat.ErrEmptyUserID
	}
	if len(chatIDs) == 0 {
		return nil
	}

	cacheKeys := make([]string, len(chatIDs))
	for i, chatID := range chatIDs {
		if chatID == "" {
			return chat.ErrEmptyChatID
		}
		cacheKeys[i] = keys.ChatUnread(chatID, userID)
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
