// Package presencesubscriber is the application-layer service that
// tracks which devices/users are currently subscribed for presence.
//
// DIRECT (CHAT_JOIN) — Redis Hash per watched user:
//
//	presence:subs:{watchedUserID}
//	  field  = subscriberDeviceID   (device watching the presence)
//	  value  = subscriberUserID     (user that owns that device)
//
// GROUP (group:chat:join) — Redis SET per group:
//
//	presence:group:subs:{groupID}
//	  members = subscriber user IDs currently viewing the group
//
// Both keys carry a TTL from redis.ttl.presence_subscribers (yaml),
// refreshed on every Subscribe / SubscribeGroup. Unsubscribe /
// UnsubscribeGroup only remove members (no TTL refresh).
//
// Naming (business vocabulary):
//   - watchedUserID       — the user whose presence is being observed
//     (chat DIRECT "receiver" / partner)
//   - subscriberDeviceID  — the observing device that joined the chat
//   - subscriberUserID    — the user who owns that observing device
//   - groupID             — the group whose presence scope is open
//
// Onion: depends only on the application Cache port, centralized key
// builders, and domain types. The Redis driver lives behind the cache
// adapter and never crosses this boundary.
package presencesubscriber

import (
	"context"
	"errors"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat"
)

// defaultSubscriptionTTL is used only when NewServiceWithTTL receives
// a non-positive duration (tests). Production injects
// redis.ttl.presence_subscribers from yaml via Wire.
const defaultSubscriptionTTL = 1 * time.Hour

var (
	errEmptySubscriberDeviceID = errors.New("presencesubscriber: empty subscriber device id")
	errEmptySubscriberUserID   = errors.New("presencesubscriber: empty subscriber user id")
	errEmptyGroupID            = errors.New("presencesubscriber: empty group id")
)

// Subscriber is one observing (user, device) pair returned by
// Subscribers. DeviceID is the Hash field; UserID is the Hash value.
type Subscriber struct {
	UserID   string
	DeviceID string
}

// PresenceSubscriber is the reusable surface callers consume. The
// interface exists so callers depend on the abstraction (and a stub can
// be injected in tests once those land).
type PresenceSubscriber interface {
	// Subscribe records that subscriberDeviceID (owned by
	// subscriberUserID) is watching watchedUserID's presence, and
	// (re)applies the configured TTL on the Hash.
	Subscribe(ctx context.Context, watchedUserID, subscriberDeviceID, subscriberUserID string) error
	// SubscribeGroup records that userID is viewing groupID's
	// presence scope (group:chat:join counterpart of Subscribe), and
	// (re)applies the configured TTL on the SET.
	SubscribeGroup(ctx context.Context, groupID, userID string) error
	// Unsubscribe removes subscriberDeviceID from watchedUserID's
	// presence Hash (HDel by device field only).
	Unsubscribe(ctx context.Context, watchedUserID, subscriberDeviceID string) error
	// UnsubscribeGroup removes userID from groupID's presence SET
	// (SRem; group:chat:leave counterpart of SubscribeGroup).
	UnsubscribeGroup(ctx context.Context, groupID, userID string) error
	// Subscribers returns every (userId, deviceId) currently watching
	// watchedUserID. A missing/empty Hash yields a non-nil empty
	// slice (no error) — callers branch on len.
	Subscribers(ctx context.Context, watchedUserID string) ([]Subscriber, error)
	// GroupSubscribers returns the subscriber user IDs currently
	// viewing each group in groupIDs, via one pipelined
	// SMembersBatch round-trip on presence:group:subs:{groupID}.
	// Result is keyed by groupID; missing/empty SETs appear as empty
	// (non-nil) slices. Empty groupIDs → empty non-nil map, nil error.
	// Empty entries in groupIDs are skipped.
	GroupSubscribers(ctx context.Context, groupIDs []string) (map[string][]string, error)
}

// Service is the canonical implementation. Stateless — every method
// hits the cache port directly; concurrency safety is delegated to the
// underlying Redis client (HSET / HDEL are atomic per field).
type Service struct {
	cache port.Cache
	ttl   time.Duration
}

// NewServiceWithTTL wires the service with an explicit Redis key TTL
// (redis.ttl.presence_subscribers from yaml in production). A
// non-positive ttl selects defaultSubscriptionTTL for tests only.
func NewServiceWithTTL(cache port.Cache, ttl time.Duration) *Service {
	if ttl <= 0 {
		ttl = defaultSubscriptionTTL
	}
	return &Service{cache: cache, ttl: ttl}
}

// Subscribe marks the subscriber device as watching watchedUserID:
//
//	HSET   presence:subs:{watchedUserID}  {subscriberDeviceID} {subscriberUserID}
//	EXPIRE presence:subs:{watchedUserID}  <configured TTL>
//
// One round-trip via HSetWithExpire. Idempotent: a repeat Subscribe
// overwrites the same field and refreshes the TTL.
func (s *Service) Subscribe(ctx context.Context, watchedUserID, subscriberDeviceID, subscriberUserID string) error {
	if err := validate(watchedUserID, subscriberDeviceID, subscriberUserID); err != nil {
		return err
	}
	return s.cache.HSetWithExpire(
		ctx,
		keys.PresenceSubscribers(watchedUserID),
		subscriberDeviceID,
		subscriberUserID,
		s.ttl,
	)
}

// SubscribeGroup marks userID as viewing groupID's presence scope:
//
//	SADD   presence:group:subs:{groupID}  {userID}
//	EXPIRE presence:group:subs:{groupID}   <configured TTL>
//
// One pipelined round-trip via SAddWithExpireBatch. Idempotent: a
// repeat SubscribeGroup re-adds the same member and refreshes the TTL.
func (s *Service) SubscribeGroup(ctx context.Context, groupID, userID string) error {
	if err := validateGroup(groupID, userID); err != nil {
		return err
	}
	return s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{{
		Key:     keys.PresenceGroupSubscribers(groupID),
		Members: []string{userID},
	}}, s.ttl)
}

// Unsubscribe removes the subscriber device from watchedUserID's Hash:
//
//	HDEL presence:subs:{watchedUserID}  {subscriberDeviceID}
//
// Single atomic HDEL. Redis auto-deletes the Hash when its last field
// is removed. A HDEL of a missing field is a harmless no-op.
func (s *Service) Unsubscribe(ctx context.Context, watchedUserID, subscriberDeviceID string) error {
	if watchedUserID == "" {
		return chat.ErrEmptyReceiverID
	}
	if subscriberDeviceID == "" {
		return errEmptySubscriberDeviceID
	}
	return s.cache.HDel(ctx, keys.PresenceSubscribers(watchedUserID), subscriberDeviceID)
}

// UnsubscribeGroup removes userID from groupID's presence SET:
//
//	SREM presence:group:subs:{groupID}  {userID}
//
// Single atomic SREM. Redis auto-deletes the SET when its last member
// is removed. A SREM of a missing member is a harmless no-op.
func (s *Service) UnsubscribeGroup(ctx context.Context, groupID, userID string) error {
	if err := validateGroup(groupID, userID); err != nil {
		return err
	}
	return s.cache.SRem(ctx, keys.PresenceGroupSubscribers(groupID), userID)
}

// Subscribers reads watchedUserID's Hash:
//
//	HGETALL presence:subs:{watchedUserID}
//
// Each Hash field/value becomes Subscriber{DeviceID: field, UserID: value}.
// Corrupt empty field/value pairs are skipped defensively. Missing key
// yields a non-nil empty slice (HGetAll semantics).
func (s *Service) Subscribers(ctx context.Context, watchedUserID string) ([]Subscriber, error) {
	if watchedUserID == "" {
		return nil, chat.ErrEmptyReceiverID
	}
	raw, err := s.cache.HGetAll(ctx, keys.PresenceSubscribers(watchedUserID))
	if err != nil {
		return nil, err
	}
	out := make([]Subscriber, 0, len(raw))
	for deviceID, userID := range raw {
		if deviceID == "" || userID == "" {
			continue
		}
		out = append(out, Subscriber{UserID: userID, DeviceID: deviceID})
	}
	return out, nil
}

// GroupSubscribers reads subscriber user IDs for many groups:
//
//	SMEMBERS presence:group:subs:{groupID}   (pipelined for every id)
//
// One network round-trip via SMembersBatch regardless of N. Empty
// groupIDs / all-blank input → empty non-nil map. Per-key empty
// results stay as empty slices so callers can range safely.
func (s *Service) GroupSubscribers(ctx context.Context, groupIDs []string) (map[string][]string, error) {
	ids := make([]string, 0, len(groupIDs))
	for _, id := range groupIDs {
		if id == "" {
			continue
		}
		ids = append(ids, id)
	}
	out := make(map[string][]string, len(ids))
	if len(ids) == 0 {
		return out, nil
	}

	cacheKeys := make([]string, len(ids))
	for i, id := range ids {
		cacheKeys[i] = keys.PresenceGroupSubscribers(id)
	}
	sets, err := s.cache.SMembersBatch(ctx, cacheKeys)
	if err != nil {
		return nil, err
	}
	for i, id := range ids {
		members := []string{}
		if i < len(sets) && sets[i] != nil {
			members = sets[i]
		}
		out[id] = members
	}
	return out, nil
}

func validate(watchedUserID, subscriberDeviceID, subscriberUserID string) error {
	if watchedUserID == "" {
		return chat.ErrEmptyReceiverID
	}
	if subscriberDeviceID == "" {
		return errEmptySubscriberDeviceID
	}
	if subscriberUserID == "" {
		return errEmptySubscriberUserID
	}
	return nil
}

func validateGroup(groupID, userID string) error {
	if groupID == "" {
		return errEmptyGroupID
	}
	if userID == "" {
		return errEmptySubscriberUserID
	}
	return nil
}
