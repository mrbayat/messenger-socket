// Package activechatsession is the application-layer service that
// tracks which chats each user has open, per device. Storage is two
// Redis SETs:
//
//   - chat:activate:{chatID}:users          — userIDs active in a chat
//   - use:activate:{userID}:chat:{chatID}:devices — that user's devices
//
// Both SETs share a TTL refreshed on Activate / Refresh. Lazy cleanup
// removes the user from the chat-level SET when their last device
// drops (atomic Lua script, see lua.go).
//
// Phase 18 redesign — the Phase 9 single-key, JSON-payload model
// (presence:user:{userID}:active_chat) is replaced. chatType is no
// longer part of the storage signature: the new keys encode the chat
// directly, and chat-type-aware gating is the caller's concern.
//
// Onion: this package depends only on application ports (Cache) and
// domain types (chat.*). The Redis driver lives behind the cache
// adapter and never crosses this boundary.
package activechatsession

import (
	"context"
	"time"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat"
)

// TTL is the per-record cache lifetime applied to active-chat-session
// keys. Defining a distinct named type keeps the application package
// free of infrastructure-side config imports — the cmd composition
// root translates from config.ActiveChatSessionConfig.TTL into this
// type via Wire.
type TTL time.Duration

// ActiveChatSessionService is the reusable surface every feature
// consumes for active-chat tracking. The interface exists so future
// callers depend on the abstraction (and so a stub can be injected in
// tests once those land).
//
// Parameter order is userID-first (partition key), then chatID, then
// deviceID — consistent with the chat domain's other multi-arg
// signatures.
type ActiveChatSessionService interface {
	Activate(ctx context.Context, userID, chatID, deviceID string) error
	Deactivate(ctx context.Context, userID, chatID, deviceID string) error
	Refresh(ctx context.Context, userID, chatID, deviceID string) error
	IsActive(ctx context.Context, userID, chatID string) (bool, error)
	ListActiveUsers(ctx context.Context, chatID, excludeUserID string) ([]string, error)
}

// Service is the canonical implementation. Stateless — all methods
// hit the cache port directly; concurrency safety is delegated to the
// underlying Redis client.
type Service struct {
	cache port.Cache
	ttl   time.Duration
}

// NewService wires the service from its two dependencies.
func NewService(cache port.Cache, ttl TTL) *Service {
	return &Service{cache: cache, ttl: time.Duration(ttl)}
}

// Activate marks (userID, deviceID) as active in chatID:
//
//	SADD   chat:activate:{chatID}:users                  userID
//	EXPIRE chat:activate:{chatID}:users                  ttl
//	SADD   use:activate:{userID}:chat:{chatID}:devices   deviceID
//	EXPIRE use:activate:{userID}:chat:{chatID}:devices   ttl
//
// All four ops pipelined into one round-trip. Idempotent: a repeat
// Activate just refreshes the TTL on both SETs.
func (s *Service) Activate(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	return s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{
		{Key: chatKey, Members: []string{userID}},
		{Key: deviceKey, Members: []string{deviceID}},
	}, s.ttl)
}

// Deactivate atomically drops deviceID from the user-in-chat device
// SET, and, if that was the user's last device for chatID, drops the
// user from the chat-level SET and deletes the now-empty device key.
//
// Executed as a single Lua script (see lua.go) — one round-trip with
// no read-modify-write race window between concurrent device drops.
// The Lua return value (remaining device count, or 0 on last-device
// cleanup) is intentionally discarded at this layer; a future
// observability phase can surface it.
func (s *Service) Deactivate(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	_, err := s.cache.Eval(ctx, luaDeactivate,
		[]string{deviceKey, chatKey},
		[]any{deviceID, userID},
	)
	return err
}

// Refresh extends the TTL on both the chat-level and device-level
// SETs:
//
//	EXPIRE chat:activate:{chatID}:users                  ttl
//	EXPIRE use:activate:{userID}:chat:{chatID}:devices   ttl
//
// Pipelined into one round-trip. Redis EXPIRE is a no-op on missing
// keys (returns 0 silently), so if either SET has already expired,
// Refresh leaves the state alone — the next Activate is what heals
// it. This is deliberate: Refresh is for keep-alive, not for
// resurrecting expired sessions.
//
// deviceID is part of the signature so the device-level key can be
// targeted; it's not used for any validation beyond the empty check.
func (s *Service) Refresh(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	return s.cache.ExpireBatch(ctx, []string{chatKey, deviceKey}, s.ttl)
}

// IsActive reports whether userID is currently active in chatID. It
// checks only the chat-level SET (SISMEMBER, O(1), one round-trip) —
// that's the right granularity for fan-out decisions like typing
// indicators and read-receipt routing. "Is this *specific* device
// active?" is a different question (future IsDeviceActive seam) and
// not conflated here.
//
// deviceID is NOT a parameter: chat-level membership is the contract.
func (s *Service) IsActive(ctx context.Context, userID, chatID string) (bool, error) {
	if userID == "" {
		return false, chat.ErrEmptyUserID
	}
	if chatID == "" {
		return false, chat.ErrEmptyChatID
	}
	return s.cache.SIsMember(ctx, keys.ChatActiveUsers(chatID), userID)
}

// ListActiveUsers returns every userID currently active in chatID,
// optionally with one userID filtered out. It reads the chat-level
// SET in a single SMEMBERS round-trip — the right granularity for
// the fan-out consumers this method exists for (typing indicators,
// presence broadcasts, active-viewer counts, live-sync diffs).
//
// excludeUserID is optional: an empty string means "no exclusion"
// (the typical use is "exclude the originator so we don't echo
// events back to them"). When the SET is missing or empty, the
// method returns a non-nil empty slice so JSON encoders emit `[]`
// rather than `null`.
//
// Return type is []string rather than a set-like map because every
// consumer iterates: there is no membership-check call site that
// would benefit from O(1) lookups, and a slice is cheaper to
// allocate, smaller per entry, and preserves Redis's reply order
// for consumers that care about determinism. Revisit only if a real
// O(1)-lookup caller appears.
func (s *Service) ListActiveUsers(ctx context.Context, chatID, excludeUserID string) ([]string, error) {
	if chatID == "" {
		return nil, chat.ErrEmptyChatID
	}
	members, err := s.cache.SMembers(ctx, keys.ChatActiveUsers(chatID))
	if err != nil {
		return nil, err
	}
	if excludeUserID == "" {
		if members == nil {
			return []string{}, nil
		}
		return members, nil
	}
	// Single-pass in-place compaction: one allocation worst case
	// (cap=len(members)), zero allocator growth events. If
	// excludeUserID isn't in the SET, the result has the same length
	// as members and still costs only this one allocation — cheaper
	// than the two-pass "find index, then append-slice-trick" idiom
	// and clearer to read.
	filtered := make([]string, 0, len(members))
	for _, m := range members {
		if m != excludeUserID {
			filtered = append(filtered, m)
		}
	}
	return filtered, nil
}

// validate runs the boundary checks for the three-arg methods.
// Centralising keeps the per-method bodies focused on storage logic.
func validate(userID, chatID, deviceID string) error {
	if userID == "" {
		return chat.ErrEmptyUserID
	}
	if chatID == "" {
		return chat.ErrEmptyChatID
	}
	if deviceID == "" {
		return chat.ErrEmptyDeviceID
	}
	return nil
}
