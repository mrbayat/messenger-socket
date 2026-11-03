// Package userpresence is the application-layer handler for the
// presence.user NATS subject. On every inbound presence event
// (ONLINE / OFFLINE for some userID), the handler routes a
// PRESENCE_UPDATE socket frame along two independent paths:
//
//   - handleChat  — devices subscribed via CHAT_JOIN
//     (presence:subs:{userID} Hash)
//   - handleGroup — users subscribed via group:chat:join
//     (presence:group:subs:{groupID} SET); stubbed empty for now
//
// FAN-OUT FLOW (chat path today):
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
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/groupinfo"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/messaging"
)

// UserPresenceSubject is the NATS subject this handler consumes.
// Injected from NATS_SUBJECT_USER_PRESENCE so the package never
// imports config.
type UserPresenceSubject string

// Handler implements port.SubjectHandler for the user-presence subject.
//
//   - dispatch — directed-routing facade for RouteToDevice fan-out
//   - presence — registry of (userId, deviceId) pairs watching a user
//   - groups   — active-group roster (ListUserActiveGroups) for the
//     group presence path
//   - subject  — env-sourced NATS subject (default presence.user)
type Handler struct {
	dispatch dispatcher.Dispatcher
	presence presencesubscribersvc.PresenceSubscriber
	groups   groupinfo.GroupInfoService
	subject  UserPresenceSubject
}

// NewHandler wires the handler from its dependencies. Returns
// *Handler (not the interface) per the project's Wire convention.
func NewHandler(
	dispatch dispatcher.Dispatcher,
	presence presencesubscribersvc.PresenceSubscriber,
	groups groupinfo.GroupInfoService,
	subject UserPresenceSubject,
) *Handler {
	return &Handler{
		dispatch: dispatch,
		presence: presence,
		groups:   groups,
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

// Handle decodes + validates the envelope, then fans out along the
// chat and group paths. Returns non-nil ONLY for genuinely malformed
// inputs (decode + validation); both fan-out paths are best-effort.
//
// TODO(last-seen-privacy): apply privacy gating — users with
// CONTACTS_ONLY / NOBODY last-seen visibility should not have their
// LastSeenAt broadcast to non-allowed recipients. Today every
// subscriber receives the raw LastSeenAt. The presenceresolver
// service already encodes this rule for the CHAT_JOIN_ACK and
// user:presence:update flows; integrate when the privacy-gated
// broadcast becomes a product requirement.
func (h *Handler) Handle(ctx context.Context, _ string, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.UserPresenceEventData](value)
	if err != nil {
		return fmt.Errorf("user-presence: decode envelope: %w", err)
	}
	if err := validateUserPresenceEvent(env.Data); err != nil {
		return fmt.Errorf("user-presence: invalid payload: %w", err)
	}

	h.handleChat(ctx, env.Data)
	h.handleGroup(ctx, env.Data)
	return nil
}

// handleChat routes PRESENCE_UPDATE to every device subscribed via
// CHAT_JOIN (presence:subs:{userID} Hash). Lookup / per-device route
// failures are logged and swallowed.
func (h *Handler) handleChat(ctx context.Context, data messaging.UserPresenceEventData) {
	watchedUserID := data.UserID

	subs, err := h.presence.Subscribers(ctx, watchedUserID)
	if err != nil {
		slog.Warn("user-presence: Subscribers lookup failed; skipping chat broadcast",
			"kind", "nats", "scope", "user_presence",
			"user_id", watchedUserID,
			"err", err)
		return
	}
	if len(subs) == 0 {
		slog.Debug("user-presence: user has no chat subscribers; nothing to emit",
			"kind", "nats", "scope", "user_presence",
			"user_id", watchedUserID,
			"status", string(data.Status))
		return
	}

	payload := response.Success(event.PresenceUpdate, presenceUpdateData{
		UserID:     watchedUserID,
		Status:     data.Status,
		LastSeenAt: data.LastSeenAt,
	})

	var failed int
	for _, sub := range subs {
		if err := h.dispatch.RouteToDevice(ctx, sub.UserID, sub.DeviceID, payload); err != nil {
			failed++
			slog.Warn("user-presence: PRESENCE_UPDATE route failed for device; continuing",
				"kind", "nats", "scope", "user_presence",
				"user_id", watchedUserID,
				"subscriber_user_id", sub.UserID,
				"subscriber_device_id", sub.DeviceID,
				"err", err)
		}
	}

	slog.Info("user-presence: PRESENCE_UPDATE chat fan-out completed",
		"kind", "nats", "scope", "user_presence",
		"user_id", watchedUserID,
		"status", string(data.Status),
		"last_seen_at", data.LastSeenAt,
		"subscriber_count", len(subs),
		"failed_count", failed)
}

// handleGroup notifies group:chat:join subscribers that a member's
// presence changed. Loads the changed user's active groups, pulls
// every group's presence subscribers in one pipelined round-trip,
// then RouteToUsers a group:presence:update frame per group
// ({groupId, status}; ONLINE → clients +1, OFFLINE → −1). The
// presence-changed user is excluded from recipients.
func (h *Handler) handleGroup(ctx context.Context, data messaging.UserPresenceEventData) {
	groupIDs, err := h.groups.ListUserActiveGroups(ctx, data.UserID)
	if err != nil {
		slog.Warn("user-presence: ListUserActiveGroups failed; skipping group broadcast",
			"kind", "nats", "scope", "user_presence",
			"user_id", data.UserID,
			"err", err)
		return
	}

	byGroup, err := h.presence.GroupSubscribers(ctx, groupIDs)
	if err != nil {
		slog.Warn("user-presence: GroupSubscribers failed; skipping group broadcast",
			"kind", "nats", "scope", "user_presence",
			"user_id", data.UserID,
			"group_count", len(groupIDs),
			"err", err)
		return
	}

	status := string(data.Status)
	var routed, failed int
	for groupID, subscribers := range byGroup {
		recipients := excludeUserID(subscribers, data.UserID)
		if len(recipients) == 0 {
			continue
		}
		payload := response.Success(event.GroupPresenceUpdate, groupmessaging.GroupPresenceUpdateData{
			GroupID: groupID,
			Status:  status,
		})
		if err := h.dispatch.RouteToUsers(ctx, recipients, payload); err != nil {
			failed++
			slog.Warn("user-presence: group:presence:update route failed; continuing",
				"kind", "nats", "scope", "user_presence",
				"user_id", data.UserID,
				"group_id", groupID,
				"recipient_count", len(recipients),
				"err", err)
			continue
		}
		routed++
	}

	slog.Info("user-presence: group:presence:update fan-out completed",
		"kind", "nats", "scope", "user_presence",
		"user_id", data.UserID,
		"status", status,
		"group_count", len(byGroup),
		"routed_groups", routed,
		"failed_groups", failed)
}

func excludeUserID(ids []string, userID string) []string {
	if len(ids) == 0 {
		return nil
	}
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, id := range ids {
		if id == "" || id == userID {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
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
