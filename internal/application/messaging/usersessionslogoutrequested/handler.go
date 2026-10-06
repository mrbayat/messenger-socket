// Package usersessionslogoutrequested is the Kafka consumer for the
// user.sessions.logout_requested topic. It only decodes and
// validates the envelope and delegates delivery to session.LogoutFanOut
// (substrate SESSION_LOGOUT per device, then user:update:devices to
// presence subscribers). This package does not emit sockets — that
// lives in the application service, same split as userdeviceschanged
// → DevicesChangedFanOut.
//
// Onion: depends on the fan-out port and domain types. Sarama types
// never reach this package — kafka.ConsumerRunner strips them
// before calling Handle.
package usersessionslogoutrequested

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/session"
)

// Handler implements port.TopicHandler for
// user.sessions.logout_requested.
type Handler struct {
	fanOut session.LogoutFanOut
}

// NewHandler wires the handler from the logout fan-out port.
func NewHandler(fanOut session.LogoutFanOut) *Handler {
	return &Handler{fanOut: fanOut}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserSessionsLogoutRequested }

// Handle decodes one Kafka payload and, on a valid envelope,
// delegates to LogoutFanOut. Decode / validation failures and
// fan-out (persist) failures return an error so the runner records
// them.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.UserSessionsLogoutRequestedEventData](value)
	if err != nil {
		return fmt.Errorf("user.sessions.logout_requested: decode envelope: %w", err)
	}

	if err := validate(envelope.Data); err != nil {
		slog.Warn("user.sessions.logout_requested: invalid payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
			"envelope_id", envelope.ID,
			"err", err)
		return fmt.Errorf("user.sessions.logout_requested: %w", err)
	}

	slog.Info("user.sessions.logout_requested: event consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"envelope_id", envelope.ID,
		"user_id", envelope.Data.UserID,
		"device_count", len(envelope.Data.Devices),
	)

	if err := h.fanOut.FanOut(ctx, envelope.Data.UserID, envelope.Data.Devices); err != nil {
		return fmt.Errorf("user.sessions.logout_requested: %w", err)
	}

	slog.Info("user.sessions.logout_requested: delegated to fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"user_id", envelope.Data.UserID,
		"device_count", len(envelope.Data.Devices),
		"event", event.SessionLogout,
	)
	return nil
}

func validate(d messaging.UserSessionsLogoutRequestedEventData) error {
	if d.UserID == "" {
		return errors.New("missing userId")
	}
	if len(d.Devices) == 0 {
		return errors.New("missing or empty devices array")
	}
	for i, deviceID := range d.Devices {
		if deviceID == "" {
			return fmt.Errorf("devices[%d] is empty", i)
		}
	}
	return nil
}

var _ port.TopicHandler = (*Handler)(nil)
