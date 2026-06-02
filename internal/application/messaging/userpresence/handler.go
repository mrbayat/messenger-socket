// Package userpresence is the application-layer handler for the
// user-presence Kafka topic. On every inbound presence event
// (ONLINE / OFFLINE for some userID), the handler fans a
// PRESENCE_UPDATE socket frame out to every user who currently
// shares an ACTIVE CHAT with that userID.
//
// FAN-OUT FLOW:
//
//	1. Decode + validate the envelope.
//	2. ListUserActiveChats(presenceUserID) → []chatID
//	   Empty (key absent OR no active chats) → return; no broadcast.
//	3. For each chatID:
//	     ListActiveUsers(chatID, excludeUserID=presenceUserID)
//	     → other users active in that chat.
//	   Per-chat failure: log + continue to the next chat (do NOT
//	   abort the whole fan-out for one chat's transport blip).
//	4. Deduplicate the unique recipient set across all chats
//	   (the same peer may appear in multiple shared chats).
//	5. EmitToRooms(rooms, response.Success(event.PresenceUpdate,
//	   {userId, status, lastSeenAt})) — ONE multi-room broadcast
//	   (single Redis PUBLISH via the Socket.IO adapter), NOT N
//	   per-recipient emits.
//
// EXCLUSION SEMANTIC: the presence-changed user is excluded from
// the recipient set via ListActiveUsers(chatID, excludeUserID=
// presenceUserID). Without this, the user would receive their own
// presence change — useless echo.
//
// TTL DESIGN PAYS OFF HERE: the per-user UserActiveChats SET has a
// longer TTL (2h) than the chat-level + device-level activity SETs
// (10m via ACTIVE_CHAT_SESSION_TTL). An OFFLINE event arriving
// shortly after a disconnect can still find the user's recent
// chats in UserActiveChats and notify their peers. Without the
// longer TTL, the inverse-lookup would be empty by the time the
// OFFLINE Kafka event lands and the broadcast would silently miss.
//
// FAILURE POLICY: best-effort throughout (per the topic's existing
// stub contract). All paths return nil at the end so the runner's
// commit-and-skip policy commits the offset — no redelivery on
// either malformed messages OR transport blips. Surface-level
// errors (decode + validation) return non-nil so the runner logs
// them; downstream-broadcast errors are logged inside the handler
// and the method returns nil (the broadcast is advisory; the next
// presence event will retry naturally).
//
// Onion: depends only on application-layer ports/services
// (port.Emitter, ActiveChatSessionService) and domain types
// (messaging envelope + payload, event constants, room builder).
// Sarama types never reach this package.
package userpresence

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	activechatsessionsvc "socket-gateway-service/internal/application/service/activechatsession"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/pkg/logger"
)

// Handler implements port.TopicHandler for the user-presence
// topic. Two injected dependencies:
//
//   - emit       — the shared port.Emitter for the
//                  multi-room PRESENCE_UPDATE broadcast.
//   - activeChats — the active-chat-session registry, used for
//                   BOTH lookups (the user's active chats AND each
//                   chat's other active users).
type Handler struct {
	emit        port.Emitter
	activeChats activechatsessionsvc.ActiveChatSessionService
}

// NewHandler wires the handler from its two dependencies. Returns
// *Handler (not the interface) per the project's Wire convention.
func NewHandler(
	emit port.Emitter,
	activeChats activechatsessionsvc.ActiveChatSessionService,
) *Handler {
	return &Handler{
		emit:        emit,
		activeChats: activeChats,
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

// Handle decodes + validates the envelope, then fans the
// PRESENCE_UPDATE broadcast out to every peer of the presence-
// changed user.
//
// Returns nil for every handled outcome (success, no active chats,
// no recipients across active chats, per-chat transport failures,
// broadcast emit failure) so the runner commits the offset without
// redelivery. Returns non-nil ONLY for genuinely malformed
// inputs (decode + validation errors) so the runner's structured
// log captures them.
//
// TODO(fanout-optimization): the per-chat ListActiveUsers loop
// issues one SMEMBERS round-trip per chat — O(N) RT for a user
// active in N chats. If the average grows large (power users in
// many chats), promote to a batched SMembersBatch variant on
// ActiveChatSessionService. The port already has SMembersBatch;
// the service wrapper is the only missing piece. Defer until
// measured.
//
// TODO(last-seen-privacy): apply privacy gating — users with
// CONTACTS_ONLY / NOBODY last-seen visibility should not have
// their LastSeenAt broadcast to non-allowed recipients. Today
// every active-chat peer receives the raw LastSeenAt. The
// presenceresolver service already encodes this rule for the
// CHAT_JOIN_ACK and user:presence:update flows; integrate when
// the privacy-gated broadcast becomes a product requirement.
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

	presenceUserID := env.Data.UserID

	// Step 1 — read the inverse-lookup SET. Empty (key absent OR
	// no active chats) means there are no peers to notify; skip
	// the broadcast entirely. port.Cache.SMembers normalises
	// missing-key to a non-nil empty slice, so a simple len check
	// suffices.
	chatIDs, err := h.activeChats.ListUserActiveChats(ctx, presenceUserID)
	if err != nil {
		// Transport failure on the inverse-lookup. Log + return
		// nil — best-effort; the next presence event will retry
		// naturally. Returning the error would just add a
		// redundant runner-side log; the WARN here carries the
		// full context.
		logger.Warn("user-presence: ListUserActiveChats failed; skipping broadcast",
			"kind", "kafka", "scope", "user_presence",
			"user_id", presenceUserID,
			"err", err)
		return nil
	}
	if len(chatIDs) == 0 {
		logger.Debug("user-presence: user has no active chats; nothing to broadcast",
			"kind", "kafka", "scope", "user_presence",
			"user_id", presenceUserID,
			"status", string(env.Data.Status))
		return nil
	}

	// Step 2 — for each chat, find the OTHER active users
	// (excluding the presence-changed user themselves; we don't
	// echo presence changes back to the source). Deduplicate
	// across chats via a set — the same peer may appear in
	// multiple shared chats; we want one PRESENCE_UPDATE per
	// recipient, not N.
	//
	// Per-chat ListActiveUsers failure is ISOLATED inside this
	// loop — one chat's transport blip logs + continues, never
	// aborts the whole broadcast for the other chats.
	recipients := make(map[string]struct{})
	for _, chatID := range chatIDs {
		users, err := h.activeChats.ListActiveUsers(ctx, chatID, presenceUserID)
		if err != nil {
			logger.Warn("user-presence: ListActiveUsers failed for chat; continuing fan-out",
				"kind", "kafka", "scope", "user_presence",
				"user_id", presenceUserID,
				"chat_id", chatID,
				"err", err)
			continue
		}
		for _, u := range users {
			recipients[u] = struct{}{}
		}
	}
	if len(recipients) == 0 {
		logger.Debug("user-presence: no recipients found across active chats; nothing to broadcast",
			"kind", "kafka", "scope", "user_presence",
			"user_id", presenceUserID,
			"chat_count", len(chatIDs))
		return nil
	}

	// Step 3 — build the room targets + payload + emit. ONE
	// EmitToRooms call for the whole deduplicated set: per the
	// port.Emitter contract, this produces a single underlying
	// broadcast (one Redis PUBLISH via the Socket.IO Redis
	// Adapter, one marshal of the payload) rather than N
	// per-recipient calls. Critical at scale — a popular user
	// going online with 1000 peers fires ONE broadcast, not 1000.
	rooms := make([]string, 0, len(recipients))
	for u := range recipients {
		rooms = append(rooms, room.UserPersonal(u))
	}

	payload := response.Success(event.PresenceUpdate, presenceUpdateData{
		UserID:     presenceUserID,
		Status:     env.Data.Status,
		LastSeenAt: env.Data.LastSeenAt,
	})

	if err := h.emit.EmitToRooms(ctx, rooms, payload); err != nil {
		// Adapter blip on the broadcast. Log + return nil —
		// best-effort; the next presence event will retry. We
		// DON'T attempt per-room retry or per-recipient fallback;
		// the multi-room emit is one indivisible op.
		logger.Error("user-presence: PRESENCE_UPDATE broadcast failed",
			"kind", "kafka", "scope", "user_presence",
			"user_id", presenceUserID,
			"status", string(env.Data.Status),
			"recipient_count", len(recipients),
			"err", err)
		return nil
	}

	logger.Info("user-presence: PRESENCE_UPDATE broadcast completed",
		"kind", "kafka", "scope", "user_presence",
		"user_id", presenceUserID,
		"status", string(env.Data.Status),
		"last_seen_at", env.Data.LastSeenAt,
		"chat_count", len(chatIDs),
		"recipient_count", len(recipients))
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
