// Package userpresence is the application-layer handler for the
// presence.user NATS subject. On every inbound presence event
// (ONLINE / OFFLINE for some userID), the handler routes a
// PRESENCE_UPDATE socket frame to every device currently SUBSCRIBED
// to that userID's presence.
//
// FAN-OUT FLOW:
//
//  1. Decode + validate the envelope (same KafkaEnvelope shape the
//     presence producer still emits; transport is NATS, schema is
//     unchanged).
//  2. Subscribers(presenceUserID) → []{userId, deviceId}
//     (presence:subs:{presenceUserID} Redis Hash via HGetAll).
//     Empty → return; nothing to emit.
//  3. Build the PRESENCE_UPDATE payload ONCE.
//  4. RouteToDevice to each subscriber. A per-target failure is logged
//     and the loop CONTINUES — one dead destination never blocks the rest.
//
// FAILURE POLICY: best-effort throughout. Surface-level errors
// (decode + validation) return non-nil so the runner logs them;
// subscriber-lookup and per-device route failures are logged inside
// the handler and the method returns nil (the broadcast is advisory;
// the next presence event will retry naturally).
//
// Onion: depends only on application-layer ports/services
// (routing Dispatcher, presencesubscriber.PresenceSubscriber) and
// domain types (messaging envelope + payload, event constants).
// nats.go types never reach this package.
package userpresence

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// UserPresenceSubject is the NATS subject this handler consumes.
// Injected from NATS_SUBJECT_USER_PRESENCE so the package never
// imports config.
type UserPresenceSubject string

// Handler implements port.SubjectHandler for the user-presence subject.
//
//   - dispatch — directed-routing facade for RouteToDevice fan-out
//   - presence — registry of (userId, deviceId) pairs watching a user
//   - subject  — env-sourced NATS subject (default presence.user)
type Handler struct {
	dispatch dispatcher.Dispatcher
	presence presencesubscribersvc.PresenceSubscriber
	subject  UserPresenceSubject
}

// NewHandler wires the handler from its dependencies. Returns
// *Handler (not the interface) per the project's Wire convention.
func NewHandler(
	dispatch dispatcher.Dispatcher,
	presence presencesubscribersvc.PresenceSubscriber,
	subject UserPresenceSubject,
) *Handler {
	return &Handler{
		dispatch: dispatch,
		presence: presence,
		subject:  subject,
	}
}

// Subject returns the NATS subject this handler consumes.
func (h *Handler) Subject() string { return string(h.subject) }

// presenceUpdateData is the wire-side `data` block carried inside
// the canonical {event, status, data} envelope (built via
// response.Success below) for PRESENCE_UPDATE.
//
// Field order matches the cross-team spec — userId first, status
// second, lastSeenAt third. JSON tags lowerCamelCase per project
// convention.
//
// Deliberately a SEPARATE type from messaging.UserPresenceEventData
// even though the fields happen to be identical today: the inbound
// producer payload contract and the outbound socket payload contract
// (to client subscribers) are independent contracts that may diverge
// (e.g., a future "lastSeenAt redaction by privacy" feature would
// change only the outbound shape). Keep them decoupled at the type
// level.
type presenceUpdateData struct {
	UserID     string                   `json:"userId"`
	Status     messaging.PresenceStatus `json:"status"`
	LastSeenAt int64                    `json:"lastSeenAt"`
}

// Handle decodes + validates the envelope, then routes PRESENCE_UPDATE
// to every device subscribed to the presence-changed user.
//
// Returns nil for every handled outcome (success, no subscribers,
// subscriber-lookup failure, per-device route failures). Returns
// non-nil ONLY for genuinely malformed inputs (decode + validation
// errors) so the runner's structured log captures them.
//
// TODO(last-seen-privacy): apply privacy gating — users with
// CONTACTS_ONLY / NOBODY last-seen visibility should not have their
// LastSeenAt broadcast to non-allowed recipients. Today every
// subscriber receives the raw LastSeenAt. The presenceresolver
// service already encodes this rule for the CHAT_JOIN_ACK and
// user:presence:update flows; integrate when the privacy-gated
// broadcast becomes a product requirement.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserPresenceEventData](value)
	if err != nil {
		return fmt.Errorf("user-presence: decode envelope: %w", err)
	}
	if err := validateUserPresenceEvent(env.Data); err != nil {
		return fmt.Errorf("user-presence: invalid payload: %w", err)
	}

	watchedUserID := env.Data.UserID

	subs, err := h.presence.Subscribers(ctx, watchedUserID)
	if err != nil {
		logger.Warn("user-presence: Subscribers lookup failed; skipping broadcast",
			"kind", "nats", "scope", "user_presence",
			"user_id", watchedUserID,
			"err", err)
		return nil
	}
	if len(subs) == 0 {
		logger.Debug("user-presence: user has no subscribers; nothing to emit",
			"kind", "nats", "scope", "user_presence",
			"user_id", watchedUserID,
			"status", string(env.Data.Status))
		return nil
	}

	payload := response.Success(event.PresenceUpdate, presenceUpdateData{
		UserID:     watchedUserID,
		Status:     env.Data.Status,
		LastSeenAt: env.Data.LastSeenAt,
	})

	var failed int
	for _, sub := range subs {
		if err := h.dispatch.RouteToDevice(ctx, sub.UserID, sub.DeviceID, payload); err != nil {
			failed++
			logger.Warn("user-presence: PRESENCE_UPDATE route failed for device; continuing",
				"kind", "nats", "scope", "user_presence",
				"user_id", watchedUserID,
				"subscriber_user_id", sub.UserID,
				"subscriber_device_id", sub.DeviceID,
				"err", err)
		}
	}

	logger.Info("user-presence: PRESENCE_UPDATE fan-out completed",
		"kind", "nats", "scope", "user_presence",
		"user_id", watchedUserID,
		"status", string(env.Data.Status),
		"last_seen_at", env.Data.LastSeenAt,
		"subscriber_count", len(subs),
		"failed_count", failed)
	return nil
}

// validateUserPresenceEvent is the minimal required-fields + enum
// check. Empty UserID rejects (cannot route a broadcast without
// it). Unknown Status rejects (every enum-aware downstream needs
// a known discriminator). LastSeenAt is NOT validated — zero is a
// valid value for ONLINE events (no meaningful last-seen yet),
// and the producer's timestamp policy isn't enforced at the
// gateway.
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
var _ port.SubjectHandler = (*Handler)(nil)
