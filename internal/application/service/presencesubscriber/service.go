// Package presencesubscriber is the application-layer service that
// tracks which socket connections are currently subscribed/present for
// a given receiver. Storage is a single Redis SET per receiver:
//
//	presence:subs:{receiverID}   — socket ids present for receiverID
//
// Members are the SENDER socket's socketID (the socket that emitted the
// CHAT_JOIN / CHAT_LEAVE event). The key carries a 2-hour TTL, refreshed
// on every Subscribe.
//
// This is the gateway's presence-subscription mechanism: CHAT_JOIN adds
// the socket, CHAT_LEAVE removes it, and the user-presence Kafka handler
// reads Subscribers to fan PRESENCE_UPDATE out to exactly these sockets.
//
// Onion: this package depends only on the application Cache port,
// centralized key builders, and domain types. The Redis driver lives
// behind the cache adapter and never crosses this boundary.
package presencesubscriber

import (
	"context"
	"errors"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat"
)

// subscriptionTTL is the lifetime applied to the
// presence:subs:{receiverID} SET, refreshed on every Subscribe.
// Hardcoded as a package constant (2h) for simplicity. Promote to a
// Wire-injected config field if a deployment ever needs to tune it.
const subscriptionTTL = 2 * time.Hour

// errEmptySocketID guards the SET-member argument. socketID is not a
// chat-domain concept, so a package-local sentinel is the natural fit
// (receiverID reuses the chat domain's ErrEmptyReceiverID).
var errEmptySocketID = errors.New("presencesubscriber: empty socket id")

// PresenceSubscriber is the reusable surface callers consume. The
// interface exists so callers depend on the abstraction (and a stub can
// be injected in tests once those land).
type PresenceSubscriber interface {
	// Subscribe adds the sender socketID to presence:subs:{receiverID}
	// and (re)applies the 2-hour TTL.
	Subscribe(ctx context.Context, receiverID, socketID string) error
	// Unsubscribe removes the sender socketID from
	// presence:subs:{receiverID}.
	Unsubscribe(ctx context.Context, receiverID, socketID string) error
	// Subscribers returns every socketID currently subscribed to
	// receiverID. A missing/empty set yields a non-nil empty slice (no
	// error) — callers branch on len.
	Subscribers(ctx context.Context, receiverID string) ([]string, error)
}

// Service is the canonical implementation. Stateless — every method
// hits the cache port directly; concurrency safety is delegated to the
// underlying Redis client (SADD / SREM are atomic).
type Service struct {
	cache port.Cache
}

// NewService wires the service from its single dependency (Cache port
// in, concrete *Service out).
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// Subscribe marks the sender socket as present for receiverID:
//
//	SADD   presence:subs:{receiverID}   socketID
//	EXPIRE presence:subs:{receiverID}   2h
//
// One round-trip via SAddWithExpireBatch. Idempotent: a repeat Subscribe
// refreshes the TTL without changing membership.
func (s *Service) Subscribe(ctx context.Context, receiverID, socketID string) error {
	if err := validate(receiverID, socketID); err != nil {
		return err
	}
	return s.cache.SAddWithExpireBatch(ctx, []port.SAddItem{
		{Key: keys.PresenceSubscribers(receiverID), Members: []string{socketID}},
	}, subscriptionTTL)
}

// Unsubscribe removes the sender socket from receiverID's presence SET:
//
//	SREM presence:subs:{receiverID}   socketID
//
// Single atomic SREM round-trip. Redis auto-deletes the SET when its
// last member is removed, so no orphan key remains. A SREM of a member
// that isn't present is a harmless no-op.
func (s *Service) Unsubscribe(ctx context.Context, receiverID, socketID string) error {
	if err := validate(receiverID, socketID); err != nil {
		return err
	}
	return s.cache.SRem(ctx, keys.PresenceSubscribers(receiverID), socketID)
}

// Subscribers reads receiverID's presence SET:
//
//	SMEMBERS presence:subs:{receiverID}
//
// Single round-trip. port.Cache.SMembers normalises a missing key to a
// non-nil empty slice, so callers get []string{} (never nil, never an
// error) when no socket is subscribed.
func (s *Service) Subscribers(ctx context.Context, receiverID string) ([]string, error) {
	if receiverID == "" {
		return nil, chat.ErrEmptyReceiverID
	}
	return s.cache.SMembers(ctx, keys.PresenceSubscribers(receiverID))
}

// validate runs the boundary checks shared by both methods.
func validate(receiverID, socketID string) error {
	if receiverID == "" {
		return chat.ErrEmptyReceiverID
	}
	if socketID == "" {
		return errEmptySocketID
	}
	return nil
}
