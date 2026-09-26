// Package presencesubscriber is the application-layer service that
// tracks which devices are currently subscribed/present for a given
// watched user's presence stream. Storage is a Redis Hash per watched
// user:
//
//	presence:subs:{watchedUserID}
//	  field  = subscriberDeviceID   (device watching the presence)
//	  value  = subscriberUserID     (user that owns that device)
//
// The Hash carries a 1-hour TTL, refreshed on every Subscribe.
//
// This is the gateway's presence-subscription mechanism: CHAT_JOIN
// adds the subscriber's (device, user) pair, CHAT_LEAVE removes the
// device field, and the user-presence Kafka handler will later read
// Subscribers to fan PRESENCE_UPDATE out (fan-out emit still deferred).
//
// Naming (business vocabulary):
//   - watchedUserID       — the user whose presence is being observed
//     (chat DIRECT "receiver" / partner)
//   - subscriberDeviceID  — the observing device that joined the chat
//   - subscriberUserID    — the user who owns that observing device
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

// subscriptionTTL is the lifetime applied to
// presence:subs:{watchedUserID}, refreshed on every Subscribe.
const subscriptionTTL = 1 * time.Hour

var (
	errEmptySubscriberDeviceID = errors.New("presencesubscriber: empty subscriber device id")
	errEmptySubscriberUserID   = errors.New("presencesubscriber: empty subscriber user id")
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
	// (re)applies the 1-hour TTL on the Hash.
	Subscribe(ctx context.Context, watchedUserID, subscriberDeviceID, subscriberUserID string) error
	// Unsubscribe removes subscriberDeviceID from watchedUserID's
	// presence Hash (HDel by device field only).
	Unsubscribe(ctx context.Context, watchedUserID, subscriberDeviceID string) error
	// Subscribers returns every (userId, deviceId) currently watching
	// watchedUserID. A missing/empty Hash yields a non-nil empty
	// slice (no error) — callers branch on len.
	Subscribers(ctx context.Context, watchedUserID string) ([]Subscriber, error)
}

// Service is the canonical implementation. Stateless — every method
// hits the cache port directly; concurrency safety is delegated to the
// underlying Redis client (HSET / HDEL are atomic per field).
type Service struct {
	cache port.Cache
	ttl   time.Duration
}

// NewService wires the service with the package default TTL (tests).
func NewService(cache port.Cache) *Service {
	return NewServiceWithTTL(cache, subscriptionTTL)
}

// NewServiceWithTTL wires the service with an explicit Redis key TTL.
func NewServiceWithTTL(cache port.Cache, ttl time.Duration) *Service {
	if ttl <= 0 {
		ttl = subscriptionTTL
	}
	return &Service{cache: cache, ttl: ttl}
}

// Subscribe marks the subscriber device as watching watchedUserID:
//
//	HSET   presence:subs:{watchedUserID}  {subscriberDeviceID} {subscriberUserID}
//	EXPIRE presence:subs:{watchedUserID}  1h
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
