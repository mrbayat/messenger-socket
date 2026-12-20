// Package userprofilepictureevents is the application-layer consumer
// for the user.profile-picture.events Kafka topic. One topic, two
// action variants:
//
//   - profile_picture.uploaded → the user uploaded a new picture
//   - profile_picture.deleted  → the user removed their picture
//
// Both variants share the same inbound shape (see
// messaging.ProfilePictureEventData: userId plus a correlation-only
// fileId; storage-internal fields are deliberately not mapped); the
// action is discriminated by the envelope's Action field. fileId is
// empty on legacy events still within topic retention, so only userId
// is validated.
//
// Responsibility split (SOLID-S): this Handler owns ONLY the
// transport-facing concerns — deserialise the envelope, validate,
// branch on action, and log/skip framing failures (bad JSON,
// unknown action). The "what to do" per action is delegated to the
// injected ProfilePictureEventHandler use-case; Phase 1 wires a
// logging-only implementation. Adding real logic later means
// swapping that implementation, not editing this file.
//
// Onion: depends only on domain types (the messaging envelope +
// payload + topic/action constants) and the inner use-case
// interface. Sarama types never reach this package — the
// infrastructure ConsumerRunner strips them to a raw []byte before
// calling Handle.
package userprofilepictureevents

import (
	"context"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for the
// user.profile-picture.events topic. Stateless beyond its single
// injected use-case; constructed once and reused across the
// consumer-group session.
type Handler struct {
	events ProfilePictureEventHandler
}

// NewHandler wires the consumer from its inner use-case. Returns
// *Handler (not the interface) per the project's Wire convention.
func NewHandler(events ProfilePictureEventHandler) *Handler {
	return &Handler{events: events}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserProfilePictureEvents }

// Handle decodes the envelope into the strongly-typed payload,
// validates it, and dispatches by action to the inner use-case.
//
// Error-safety policy (this phase): framing failures — a malformed
// envelope, a missing userId, or an unknown action — are LOGGED and
// SKIPPED here (return nil) so the runner commits the offset and the
// poison message is not endlessly reprocessed, and the consumer
// never crashes. Errors surfaced by the use-case are returned to the
// runner, which logs them under its commit-and-continue policy.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.ProfilePictureEventData](value)
	if err != nil {
		// Malformed message — log and skip, do not crash.
		slog.Error("user.profile-picture.events: decode envelope failed",
			"err", err,
		)
		return nil
	}

	if env.Data.UserID == "" {
		slog.Error("user.profile-picture.events: missing userId in payload",
			"id", env.ID,
			"action", env.Action,
		)
		return nil
	}

	evt := ProfilePictureEvent{
		EventID:   env.ID,
		UserID:    env.Data.UserID,
		FileID:    env.Data.FileID,
		Timestamp: env.Timestamp,
	}

	switch env.Action {
	case messaging.ActionProfilePictureUploaded:
		if err := h.events.OnUploaded(ctx, evt); err != nil {
			return fmt.Errorf("user.profile-picture.events: handle uploaded: %w", err)
		}
		return nil
	case messaging.ActionProfilePictureDeleted:
		if err := h.events.OnDeleted(ctx, evt); err != nil {
			return fmt.Errorf("user.profile-picture.events: handle deleted: %w", err)
		}
		return nil
	default:
		// Unknown action — log a warning and skip, do not crash.
		slog.Warn("user.profile-picture.events: unknown action, skipping",
			"id", env.ID,
			"action", env.Action,
			"userId", env.Data.UserID,
		)
		return nil
	}
}
