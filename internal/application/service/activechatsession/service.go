// Package activechatsession is the application-layer service that
// tracks which chats each user has open, per device. Storage is
// THREE Redis SETs, maintained in lock-step:
//
//   - chat:activate:{chatID}:users                  — users in chat
//   - use:activate:{userID}:chat:{chatID}:devices   — user's devices in chat
//   - user:activate:{userID}:chats                  — chats user is in
//
// The third SET (UserActiveChats) is the inverse-lookup of the
// first from the user's perspective; consumers that need "which
// chats is this user active in?" read it directly instead of
// scanning every chat.
//
// DIVERGENT TTLs: the chat-level + device-level SETs share the
// configured s.ttl (typically 10 minutes via
// ACTIVE_CHAT_SESSION_TTL — moment-to-moment activity tracking).
// The user-chats SET uses the LONGER userActiveChatsTTL package
// constant (2 hours today) — the per-user "recent active chats"
// view is expected to outlive momentary disconnects. Both TTLs
// are refreshed on Activate / Refresh in separate batched
// round-trips (two RTs per call).
//
// Lazy cleanup atomically drops both the chat-level membership
// AND the user→chat entry when the user's last device for a
// given chat drops (atomic Lua script, see lua.go) — the
// divergent TTLs do not affect the lock-step Deactivate
// invariant.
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

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat"
)

// TTL is the per-record cache lifetime applied to the chat-level
// (ChatActiveUsers) and device-level (UserChatDevices) SETs.
// Defining a distinct named type keeps the application package free
// of infrastructure-side config imports — the cmd composition root
// translates from config.ActiveChatSessionConfig.TTL into this type
// via Wire.
//
// NOT applied to UserActiveChats — that SET uses the longer
// userActiveChatsTTL package constant (see below).
type TTL time.Duration

// userActiveChatsTTL is the lifetime applied to the per-user
// UserActiveChats(userID) SET (the inverse-lookup of
// ChatActiveUsers from the user's perspective). Refreshed on
// every Activate / Refresh via a SECOND batched call alongside
// the chat-level + device-level refresh.
//
// 2h chosen as a deliberately LONGER window than the chat-level
// + device-level TTL (typically 10 minutes via
// ACTIVE_CHAT_SESSION_TTL): the per-user-chats view tracks
// recent chat activity, and consumers querying "which chats has
// this user been active in lately?" expect that view to outlive
// the moment-to-moment per-device activity tracking. A user who
// briefly drops a connection should still appear in their own
// "active chats" view for several heartbeats.
//
// Hardcoded as a package constant for simplicity — no deployment
// today needs to tune it. If a future deployment does, promote
// to a sibling config field (e.g.,
// config.ActiveChatSessionConfig.UserActiveChatsTTL → a typed
// alias → Wire-injected, mirroring the existing TTL field).
const userActiveChatsTTL = 2 * time.Hour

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
	ListUserActiveChats(ctx context.Context, userID string) ([]string, error)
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
//	EXPIRE chat:activate:{chatID}:users                  s.ttl        (chat+device TTL)
//	SADD   use:activate:{userID}:chat:{chatID}:devices   deviceID
//	EXPIRE use:activate:{userID}:chat:{chatID}:devices   s.ttl        (chat+device TTL)
//	SADD   user:activate:{userID}:chats                  chatID
//	EXPIRE user:activate:{userID}:chats                  userActiveChatsTTL  (longer)
//
// TWO round-trips: the chat-level + device-level SETs share the
// configured s.ttl (chat-and-device-scoped activity tracking,
// typically ~10 minutes); the per-user-chats SET uses the longer
// userActiveChatsTTL constant (2 hours today). Both halves use
// SAddWithExpireBatch internally (each is one pipelined RT).
//
// Atomicity: lockstep across the three SETs is preserved on the
// REMOVAL side by the Deactivate Lua script — there the three
// SREMs run in one server-side atomic block. On the addition
// side, a transient failure between the two round-trips here
// leaves a window where the chat-level + device-level entries
// landed but the user-chats entry didn't; the next Activate
// retries both, and the inconsistency self-heals.
//
// Idempotent: a repeat Activate refreshes the TTL on all three
// SETs without changing membership.
func (s *Service) Activate(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	userChatsKey := keys.UserActiveChats(userID)

	// Chat-level + device-level — configured TTL (typically 10m).
	if err := s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{
		{Key: chatKey, Members: []string{userID}},
		{Key: deviceKey, Members: []string{deviceID}},
	}, s.ttl); err != nil {
		return err
	}
	// User-chats — longer TTL (2h). Separate call because the
	// port's SAddWithExpireBatch applies one TTL across all items
	// per call.
	return s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{
		{Key: userChatsKey, Members: []string{chatID}},
	}, userActiveChatsTTL)
}

// Deactivate atomically drops deviceID from the user-in-chat device
// SET, and, if that was the user's last device for chatID, also:
//
//   - drops the user from the chat-level SET (ChatActiveUsers),
//   - drops the chatID from the user-chats SET (UserActiveChats),
//   - deletes the now-empty device key.
//
// All inside one Lua round-trip (see lua.go) — no read-modify-write
// race between concurrent device drops, AND no race between
// dropping the user from ChatActiveUsers and dropping the chat
// from UserActiveChats (the two inverse-lookup SETs MUST stay in
// lock-step; doing them separately would create an observability
// window where "user X is active in chat Y" disagrees between the
// two views).
//
// The Lua return value (remaining device count, or 0 on last-device
// cleanup) is intentionally discarded at this layer; a future
// observability phase can surface it.
func (s *Service) Deactivate(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	userChatsKey := keys.UserActiveChats(userID)
	_, err := s.cache.Eval(ctx, luaDeactivate,
		[]string{deviceKey, chatKey, userChatsKey},
		[]any{deviceID, userID, chatID},
	)
	return err
}

// Refresh extends the TTL on all three SETs:
//
//	EXPIRE chat:activate:{chatID}:users                  s.ttl                (chat+device TTL)
//	EXPIRE use:activate:{userID}:chat:{chatID}:devices   s.ttl                (chat+device TTL)
//	EXPIRE user:activate:{userID}:chats                  userActiveChatsTTL   (longer)
//
// TWO round-trips: the chat-level + device-level EXPIREs share the
// configured s.ttl in one pipelined ExpireBatch; the user-chats
// EXPIRE uses the longer userActiveChatsTTL constant in a second
// pipelined ExpireBatch. Both halves use the existing port
// primitive; no per-key-TTL extension to the port required.
//
// Redis EXPIRE is a no-op on missing keys (returns 0 silently), so
// if any SET has already expired, Refresh leaves the state alone —
// the next Activate is what heals it. This is deliberate: Refresh
// is for keep-alive, not for resurrecting expired sessions.
//
// deviceID is part of the signature so the device-level key can be
// targeted; it's not used for any validation beyond the empty check.
func (s *Service) Refresh(ctx context.Context, userID, chatID, deviceID string) error {
	if err := validate(userID, chatID, deviceID); err != nil {
		return err
	}
	chatKey := keys.ChatActiveUsers(chatID)
	deviceKey := keys.UserChatDevices(userID, chatID)
	userChatsKey := keys.UserActiveChats(userID)

	// Chat-level + device-level — configured TTL (typically 10m).
	if err := s.cache.ExpireBatch(ctx, []string{chatKey, deviceKey}, s.ttl); err != nil {
		return err
	}
	// User-chats — longer TTL (2h). Separate call because the port's
	// ExpireBatch applies one TTL across all keys per call.
	return s.cache.ExpireBatch(ctx, []string{userChatsKey}, userActiveChatsTTL)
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

// ListUserActiveChats returns every chatID userID is currently
// active in — the inverse view of ListActiveUsers. Single
// SMEMBERS round-trip on UserActiveChats(userID). Missing key
// returns a non-nil empty slice (port.Cache.SMembers normalises
// this) — callers can branch on len(result) without a separate
// existence check.
//
// Use this for fan-outs that iterate the user's recent chats
// (e.g., the user-presence broadcast publishes PRESENCE_UPDATE
// to peers across all the user's active chats). The SET's
// userActiveChatsTTL (2h today) is longer than the chat-level
// + device-level TTL, so the answer here remains useful even
// shortly after a momentary disconnect.
//
// Failure: surfaces the underlying Redis transport error
// verbatim (caller decides whether to log + skip or propagate).
func (s *Service) ListUserActiveChats(ctx context.Context, userID string) ([]string, error) {
	if userID == "" {
		return nil, chat.ErrEmptyUserID
	}
	return s.cache.SMembers(ctx, keys.UserActiveChats(userID))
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
