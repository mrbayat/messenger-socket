// Package userdeviceschanged is the Kafka consumer for the
// user.devices.changed topic. It only decodes the envelope and
// delegates delivery to userdevice.DevicesChangedFanOut
// (user:update:devices). This package does not list presence
// subscribers or emit sockets — that lives in the application
// service, same split as mediaevent → PeerConnectionQualityFanOut.
//
// Onion: depends on the fan-out port and domain types. Sarama types
// never reach this package — kafka.ConsumerRunner strips them
// before calling Handle.
package userdeviceschanged

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/userdevice"
)

// Handler implements port.TopicHandler for user.devices.changed.
type Handler struct {
	fanOut userdevice.DevicesChangedFanOut
}

// NewHandler wires the handler from the devices-changed fan-out port.
func NewHandler(fanOut userdevice.DevicesChangedFanOut) *Handler {
	return &Handler{fanOut: fanOut}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserDevicesChanged }

// Handle decodes one Kafka payload and, on a valid userId, delegates
// to DevicesChangedFanOut. Decode / missing-userId failures return
// an error so the runner records them; fan-out is best-effort and
// Handle still returns nil after a successful decode.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	envelope, err := messaging.DecodeEnvelope[messaging.UserDevicesChangedEventData](value)
	if err != nil {
		return fmt.Errorf("user.devices.changed: decode envelope: %w", err)
	}
	slog.Info("user.devices.changed: event consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
		"envelope_id", envelope.ID)

	if envelope.Data.UserID == "" {
		slog.Warn("user.devices.changed: invalid payload (missing userId); skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
			"envelope_id", envelope.ID)
		return errors.New("user.devices.changed: missing userId")
	}

	h.fanOut.FanOut(ctx, envelope.Data.UserID)

	slog.Info("user.devices.changed: delegated to fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
		"user_id", envelope.Data.UserID, "event", event.UserUpdateDevices)
	return nil
}

var _ port.TopicHandler = (*Handler)(nil)
