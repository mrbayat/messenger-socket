// Package userpresence is the application-layer handler for the
// user-presence Kafka topic. THIS PHASE: consumption pipeline only —
// envelope decode + minimal validation + structured log. The future
// broadcast / cache / privacy work is reserved by TODO markers
// inside Handle.
//
// Mirrors the project's existing single-payload consumer shape
// (e.g., usercontactsupdated): one Handler struct implements
// port.TopicHandler directly; no separate
// EventHandler / TopicHandler split. Adding more behaviour later
// happens INSIDE Handle (or via a swap to the interface-pair shape
// if a second consumer ever needs the same logging stub) — the
// shape stays consistent across topics today.
//
// Onion: depends only on application-layer / domain types
// (messaging envelope + payload, pkg/logger). Sarama types never
// reach this package; raw []byte enters via port.TopicHandler.Handle
// and is unwrapped by messaging.DecodeEnvelope.
package userpresence

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// Handler implements port.TopicHandler for the user-presence topic.
// Stateless beyond its (currently zero) injected dependencies; the
// future implementation phase grows the dependency set as the stub
// becomes real.
type Handler struct{}

// NewHandler constructs the handler. Returns *Handler (not the
// interface) per the project convention — Wire binds the topic-set
// slice from concrete types.
func NewHandler() *Handler {
	return &Handler{}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserPresence }

// Handle implements port.TopicHandler.Handle.
//
// Flow:
//
//	raw bytes → DecodeEnvelope[UserPresenceEventData]
//	         → action discriminator switch
//	         → validate(UserID + Status enum)
//	         → log + return (no business effect yet)
//
// Failure policy: a decode error or validation error returns an
// error; the runner's commit-and-skip policy (per port.TopicHandler
// docs and the ConsumerRunner contract) commits the offset and
// continues — no redelivery of structurally bad messages.
//
// THIS HANDLER DOES NOTHING ELSE YET. It is intentionally a logging
// stub so the consumer pipeline is in place ahead of the broadcast
// implementation. The TODO markers below name the slots the next
// phase fills:
//
// TODO(presence-broadcast): on ONLINE / OFFLINE, fan the update out
//
//	to the user's subscribed contacts via per-user personal rooms.
//	Reuses the project's emitter pattern (see usercontactsupdated.
//	Handler for the shape — single Emitter dep, EmitToRooms call).
//
// TODO(last-seen-visibility): apply privacy rules — users with the
//
//	CONTACTS_ONLY or NOBODY visibility setting must NOT have
//	LastSeenAt forwarded to non-allowed recipients. Either filter
//	per-recipient (slower, simpler) or partition recipients by
//	visibility allowed/disallowed (two emits with different
//	payloads). Privacy data lives in the user-settings cache
//	warmed via the user-cache-bootstrap phase.
//
// TODO(fanout-optimization): for users with many subscribers, N
//
//	individual EmitToRooms calls become expensive. Either batch
//	via the multi-room broadcast primitive, or switch model to a
//	per-user presence room that subscribers join at connect time
//	(eliminates the per-subscriber emit at the cost of a
//	subscription-side change). Pick after measuring at scale.
//
// TODO(presence-cache): write presence:{userId} = {status,
//
//	lastSeenAt} to Redis with TTL on each event so a freshly
//	IDENTIFY'd client can fetch initial presence-of-contacts state
//	without a Kafka replay. TTL ≈ heartbeat-interval × 2 (so a
//	missed OFFLINE event self-heals on cache expiry). Lives next
//	to the existing Cache port; no new infrastructure needed.
//
// TODO(dead-letter): when persistent malformed payloads become a
//
//	concern, replace the commit-and-skip with DLQ routing at the
//	runner layer. Per-handler concern is just whether the error is
//	"poison message" (skip) vs. "transient infrastructure" (retry);
//	today every error here is poison.
func (h *Handler) Handle(_ context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserPresenceEventData](value)

	if err != nil {
		return fmt.Errorf("user-presence: decode envelope: %w", err)
	}

	if err := validateUserPresenceEvent(env.Data); err != nil {
		// Malformed payload — log + surface; the runner commits and
		// skips per its documented policy, so this never redelivers.
		return fmt.Errorf("user-presence: invalid payload: %w", err)
	}

	// Structured log — the entire "business effect" of this phase.
	// userId / status / lastSeenAt only; the envelope's metadata
	// (service / version) is intentionally omitted per spec.
	logger.Info("user-presence: event received",
		"kind", "kafka", "scope", "user_presence",
		"user_id", env.Data.UserID,
		"status", string(env.Data.Status),
		"last_seen_at", env.Data.LastSeenAt)
	return nil
}

// validateUserPresenceEvent is the minimal required-fields + enum
// check. The handler-side business validation (known user, allowed
// transition, dedup window) is for the future broadcast phase.
//
// Empty UserID rejects (cannot route a broadcast without it).
// Unknown Status rejects (every enum-aware downstream needs to know
// the discriminator). LastSeenAt is NOT validated: zero is valid
// for ONLINE events (no last-seen needed), and the producer's
// timestamp policy isn't enforced at the gateway.
func validateUserPresenceEvent(e messaging.UserPresenceEventData) error {
	if e.UserID == "" {
		return errors.New("userId is required")
	}
	switch e.Status {
	case messaging.PresenceStatusOnline, messaging.PresenceStatusOffline:
		return nil
	default:
		return fmt.Errorf("unknown status %q", e.Status)
	}
}

// Compile-time assertion: Handler satisfies the framework's contract.
var _ port.TopicHandler = (*Handler)(nil)
