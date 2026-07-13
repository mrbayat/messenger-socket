// Package userpresence is the application-layer handler for the
// user-presence Kafka topic. On every inbound presence event
// (ONLINE / OFFLINE for some userID), the handler emits a
// PRESENCE_UPDATE socket frame to every socket currently SUBSCRIBED
// to that userID's presence.
//
// FAN-OUT FLOW (Phase 2 — subscriber-set based):
//
//  1. Decode + validate the envelope.
//  2. Subscribers(presenceUserID) → []socketID
//     (the Phase 1 presence:subs:{presenceUserID} Redis SET, members
//     are socket IDs). Empty (key absent OR no subscribers) → return;
//     nothing to emit.
//  3. Build the PRESENCE_UPDATE payload ONCE.
//  4. EmitToSocket the payload to each subscribed socket ID. A
//     per-socket emit failure is logged and the loop CONTINUES — one
//     dead socket never blocks delivery to the rest.
//
// This replaces the prior active-chat-room fan-out: presence is now
// delivered to exactly the sockets that subscribed via CHAT_JOIN
// (Phase 1 presencesubscriber.Service), addressed by socket id rather
// than by per-user room membership.
//
// FAILURE POLICY: best-effort throughout (per the topic's existing
// stub contract). All paths return nil at the end so the runner's
// commit-and-skip policy commits the offset — no redelivery on either
// malformed messages OR transport blips. Surface-level errors (decode
// + validation) return non-nil so the runner logs them; the
// subscriber-lookup and per-socket emit failures are logged inside the
// handler and the method returns nil (the broadcast is advisory; the
// next presence event will retry naturally).
//
// Onion: depends only on application-layer ports/services
// (port.Emitter, presencesubscriber.PresenceSubscriber) and domain
// types (messaging envelope + payload, event constants). Sarama types
// never reach this package.
package userpresence

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the user-presence
// topic. Two injected dependencies:
//
//   - emit     — the shared port.Emitter for the per-socket
//     PRESENCE_UPDATE delivery.
//   - presence — the Phase 1 presence-subscriber registry, used to
//     resolve the socket IDs subscribed to a user's
//     presence (presence:subs:{userID}).
type Handler struct {
	emit     port.Emitter
	presence presencesubscribersvc.PresenceSubscriber
}

// NewHandler wires the handler from its two dependencies. Returns
// *Handler (not the interface) per the project's Wire convention.
func NewHandler(
	emit port.Emitter,
	presence presencesubscribersvc.PresenceSubscriber,
) *Handler {
	return &Handler{
		emit:     emit,
		presence: presence,
	}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserPresence }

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
// Kafka payload contract (from the presence producer) and the
// outbound socket payload contract (to client subscribers) are
// independent contracts that may diverge (e.g., a future
// "lastSeenAt redaction by privacy" feature would change only the
// outbound shape). Keep them decoupled at the type level.
type presenceUpdateData struct {
	UserID     string                   `json:"userId"`
	Status     messaging.PresenceStatus `json:"status"`
	LastSeenAt int64                    `json:"lastSeenAt"`
}

// Handle decodes + validates the envelope, then emits the
// PRESENCE_UPDATE frame to every socket subscribed to the presence-
// changed user.
//
// Returns nil for every handled outcome (success, no subscribers,
// subscriber-lookup failure, per-socket emit failures) so the runner
// commits the offset without redelivery. Returns non-nil ONLY for
// genuinely malformed inputs (decode + validation errors) so the
// runner's structured log captures them.
//
// TODO(last-seen-privacy): apply privacy gating — users with
// CONTACTS_ONLY / NOBODY last-seen visibility should not have their
// LastSeenAt broadcast to non-allowed recipients. Today every
// subscriber receives the raw LastSeenAt. The presenceresolver
// service already encodes this rule for the CHAT_JOIN_ACK and
// user:presence:update flows; integrate when the privacy-gated
// broadcast becomes a product requirement.
//
// TODO(dead-letter): when persistent malformed payloads become a
// concern, replace the commit-and-skip with DLQ routing at the
// runner layer.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserPresenceEventData](value)
	if err != nil {
		return fmt.Errorf("user-presence: decode envelope: %w", err)
	}
	if err := validateUserPresenceEvent(env.Data); err != nil {
		// Malformed payload — log + surface; the runner commits
		// and skips per its documented policy, so this never
		// redelivers.
		return fmt.Errorf("user-presence: invalid payload: %w", err)
	}

	// TODO(routing): presence subscriber fan-out not migrated — Subscribers(userID) → []socketID → EmitToSocket; needs directed Route replacement (see directed-routing-cutover-migration-map.md §STOP-2)
	// presenceUserID := env.Data.UserID
	//
	// // Step 1 — resolve the subscribed socket IDs from the Phase 1
	// // presence:subs:{presenceUserID} SET. Empty (key absent OR no
	// // subscribers) means nobody is listening; skip the emit entirely.
	// // Subscribers normalises missing-key to a non-nil empty slice, so
	// // a simple len check suffices.
	// socketIDs, err := h.presence.Subscribers(ctx, presenceUserID)
	// if err != nil {
	// 	// Transport failure on the subscriber lookup. Log + return
	// 	// nil — best-effort; the next presence event will retry
	// 	// naturally. Returning the error would just add a redundant
	// 	// runner-side log; the WARN here carries the full context.
	// 	logger.Warn("user-presence: Subscribers lookup failed; skipping broadcast",
	// 		"kind", "kafka", "scope", "user_presence",
	// 		"user_id", presenceUserID,
	// 		"err", err)
	// 	return nil
	// }
	// if len(socketIDs) == 0 {
	// 	logger.Debug("user-presence: user has no subscribers; nothing to emit",
	// 		"kind", "kafka", "scope", "user_presence",
	// 		"user_id", presenceUserID,
	// 		"status", string(env.Data.Status))
	// 	return nil
	// }
	//
	// // Step 2 — build the payload ONCE and reuse it for every socket.
	// payload := response.Success(event.PresenceUpdate, presenceUpdateData{
	// 	UserID:     presenceUserID,
	// 	Status:     env.Data.Status,
	// 	LastSeenAt: env.Data.LastSeenAt,
	// })
	//
	// // Step 3 — emit to each subscribed socket. A per-socket failure is
	// // logged and the loop CONTINUES so one dead socket doesn't abort
	// // delivery to the rest. EmitToSocket addresses the socket directly
	// // (routed across the cluster by the Socket.IO Redis Adapter).
	// var failed int
	// for _, socketID := range socketIDs {
	// 	if err := h.emit.EmitToSocket(ctx, socketID, payload); err != nil {
	// 		failed++
	// 		logger.Warn("user-presence: PRESENCE_UPDATE emit failed for socket; continuing",
	// 			"kind", "kafka", "scope", "user_presence",
	// 			"user_id", presenceUserID,
	// 			"socket_id", socketID,
	// 			"err", err)
	// 	}
	// }
	//
	// logger.Info("user-presence: PRESENCE_UPDATE emit completed",
	// 	"kind", "kafka", "scope", "user_presence",
	// 	"user_id", presenceUserID,
	// 	"status", string(env.Data.Status),
	// 	"last_seen_at", env.Data.LastSeenAt,
	// 	"subscriber_count", len(socketIDs),
	// 	"failed_count", failed)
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
var _ port.TopicHandler = (*Handler)(nil)
