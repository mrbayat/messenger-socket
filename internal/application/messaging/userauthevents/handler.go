// Package userauthevents is the Kafka consumer for TopicUserAuthEvents
// (user-auth.events transactional outbox). Today it handles
// ActionUserSessionLogoutRequested (singular deviceId) by delegating
// to session.LogoutFanOut — same substrate SESSION_LOGOUT path as the
// legacy usersessionslogoutrequested consumer.
//
// Unknown actions on this topic are skipped (return nil) so future
// outbox event types (e.g. user.created) do not fail the consumer.
//
// Onion: depends on the fan-out port and domain types. Sarama types
// never reach this package — kafka.ConsumerRunner strips them before
// calling Handle.
package userauthevents

import (
	"context"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/session"
)

const component = "user-auth-events"

// Handler implements port.TopicHandler for user-auth.events.
type Handler struct {
	fanOut session.LogoutFanOut
}

// NewHandler wires the handler from the logout fan-out port.
func NewHandler(fanOut session.LogoutFanOut) *Handler {
	return &Handler{fanOut: fanOut}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserAuthEvents }

// Handle decodes one outbox envelope. Unknown actions are skipped.
// Missing userId/deviceId on the logout action and fan-out failures
// return an error so the runner records them.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.UserAuthSessionLogoutRequestedData](value)
	if err != nil {
		return fmt.Errorf("user-auth.events: decode envelope: %w", err)
	}

	if envelope.Action != messaging.ActionUserSessionLogoutRequested {
		slog.InfoContext(ctx, "user-auth.events: unknown action, skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "USER_AUTH_EVENTS",
			"component", component,
			"envelope_id", envelope.ID,
			"event.action", envelope.Action,
		)
		return nil
	}

	userID, devices, err := messaging.NormalizeSingleDeviceLogout(envelope.Data.UserID, envelope.Data.DeviceID)
	if err != nil {
		slog.WarnContext(ctx, "user-auth.events: invalid logout payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
			"component", component,
			"envelope_id", envelope.ID,
			"err", err,
		)
		return fmt.Errorf("user-auth.events: %w", err)
	}

	slog.InfoContext(ctx, "user-auth.events: logout_requested consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"envelope_id", envelope.ID,
		"user_id", userID,
		"device_id", devices[0],
		"event.action", envelope.Action,
	)

	if err := h.fanOut.FanOut(ctx, userID, devices); err != nil {
		return fmt.Errorf("user-auth.events: %w", err)
	}

	slog.InfoContext(ctx, "user-auth.events: delegated to fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"user_id", userID,
		"device_count", len(devices),
		"event", event.SessionLogout,
	)
	return nil
}

var _ port.TopicHandler = (*Handler)(nil)
