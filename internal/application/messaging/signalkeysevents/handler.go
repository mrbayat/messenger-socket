// Package signalkeysevents is the Kafka consumer for
// TopicSignalKeysEvents (signal-keys.events transactional outbox).
// One topic, four actions today:
//
//   - user.device.added   → ephemeral user:update:devices
//   - user.device.removed → SESSION_LOGOUT (one device) + user:update:devices
//   - user.deleted        → SESSION_LOGOUT (deviceIds) + user:update:devices
//   - key_bundle.opk.low  → ephemeral DEVICE_OPK_LOW to the target device
//
// Socket event names and payloads are unchanged from the legacy
// dedicated-topic consumers this package replaces.
//
// Unknown actions are skipped (return nil) so producers can ship new
// outbox events without coordinated gateway deploys.
//
// Onion: depends on application ports and domain types. Sarama types
// never reach this package — kafka.ConsumerRunner strips them before
// calling Handle.
package signalkeysevents

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/session"
)

const component = "signal-keys-events"

// Handler implements port.TopicHandler for signal-keys.events.
type Handler struct {
	dispatch dispatcher.Dispatcher
	logout   session.LogoutFanOut
	presence presencesubscribersvc.PresenceSubscriber
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	dispatch dispatcher.Dispatcher,
	logout session.LogoutFanOut,
	presence presencesubscribersvc.PresenceSubscriber,
) *Handler {
	return &Handler{dispatch: dispatch, logout: logout, presence: presence}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicSignalKeysEvents }

// Handle peeks Action then dispatches to the matching sub-handler.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("signal-keys.events: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionUserDeviceAdded:
		return h.handleDeviceAdded(ctx, raw.ID, raw.Data)
	case messaging.ActionUserDeviceRemoved:
		return h.handleDeviceRemoved(ctx, raw.ID, raw.Data)
	case messaging.ActionUserDeleted:
		return h.handleUserDeleted(ctx, raw.ID, raw.Data)
	case messaging.ActionKeyBundleOPKLow:
		return h.handleOPKLow(ctx, raw.ID, raw.Data)
	default:
		slog.InfoContext(ctx, "signal-keys.events: unknown action, skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SIGNAL_KEYS_EVENTS",
			"component", component,
			"envelope_id", raw.ID,
			"event.action", raw.Action,
		)
		return nil
	}
}

var _ port.TopicHandler = (*Handler)(nil)
