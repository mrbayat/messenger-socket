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
	"errors"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/session"
	"socket-gateway-service/internal/domain/userdevice"
)

const component = "signal-keys-events"

// Handler implements port.TopicHandler for signal-keys.events.
type Handler struct {
	dispatch dispatcher.Dispatcher
	logout   session.LogoutFanOut
	devices  userdevice.DevicesChangedFanOut
}

// NewHandler wires the handler from its fan-out dependencies.
func NewHandler(
	dispatch dispatcher.Dispatcher,
	logout session.LogoutFanOut,
	devices userdevice.DevicesChangedFanOut,
) *Handler {
	return &Handler{dispatch: dispatch, logout: logout, devices: devices}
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

func (h *Handler) handleDeviceAdded(ctx context.Context, envelopeID string, data json.RawMessage) error {
	var payload messaging.UserDeviceAddedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.device.added data: %w", err)
	}
	if payload.UserID == "" {
		slog.WarnContext(ctx, "signal-keys.events: invalid device.added payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
			"component", component,
			"envelope_id", envelopeID,
		)
		return errors.New("signal-keys.events: missing userId")
	}

	slog.InfoContext(ctx, "signal-keys.events: user.device.added consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
		"component", component,
		"envelope_id", envelopeID,
		"user_id", payload.UserID,
		"device_id", payload.DeviceID,
	)

	h.devices.FanOut(ctx, payload.UserID)

	slog.InfoContext(ctx, "signal-keys.events: delegated to devices fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
		"component", component,
		"user_id", payload.UserID,
		"event", event.UserUpdateDevices,
	)
	return nil
}

func (h *Handler) handleDeviceRemoved(ctx context.Context, envelopeID string, data json.RawMessage) error {
	var payload messaging.UserDeviceRemovedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.device.removed data: %w", err)
	}

	userID, devices, err := messaging.NormalizeSingleDeviceLogout(payload.UserID, payload.DeviceID)
	if err != nil {
		slog.WarnContext(ctx, "signal-keys.events: invalid device.removed payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
			"component", component,
			"envelope_id", envelopeID,
			"err", err,
		)
		return fmt.Errorf("signal-keys.events: %w", err)
	}

	slog.InfoContext(ctx, "signal-keys.events: user.device.removed consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"envelope_id", envelopeID,
		"user_id", userID,
		"device_id", devices[0],
	)

	if err := h.logout.FanOut(ctx, userID, devices); err != nil {
		return fmt.Errorf("signal-keys.events: %w", err)
	}

	slog.InfoContext(ctx, "signal-keys.events: delegated to logout fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"user_id", userID,
		"device_count", len(devices),
		"event", event.SessionLogout,
	)
	return nil
}

func (h *Handler) handleUserDeleted(ctx context.Context, envelopeID string, data json.RawMessage) error {
	var payload messaging.UserDeletedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.deleted data: %w", err)
	}
	if payload.UserID == "" {
		slog.WarnContext(ctx, "signal-keys.events: invalid user.deleted payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
			"component", component,
			"envelope_id", envelopeID,
		)
		return errors.New("signal-keys.events: missing userId")
	}

	slog.InfoContext(ctx, "signal-keys.events: user.deleted consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"envelope_id", envelopeID,
		"user_id", payload.UserID,
		"device_count", len(payload.DeviceIDs),
	)

	if err := h.logout.FanOut(ctx, payload.UserID, payload.DeviceIDs); err != nil {
		return fmt.Errorf("signal-keys.events: %w", err)
	}

	slog.InfoContext(ctx, "signal-keys.events: delegated to logout fan-out",
		"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
		"component", component,
		"user_id", payload.UserID,
		"device_count", len(payload.DeviceIDs),
		"event", event.SessionLogout,
	)
	return nil
}

// nudgeData is the minimal DEVICE_OPK_LOW socket payload — a trigger,
// not a data transfer. The string sentinel "LOW" leaves room for
// future granularity without breaking the wire field's type.
type nudgeData struct {
	Remaining string `json:"remaining"`
}

func (h *Handler) handleOPKLow(ctx context.Context, envelopeID string, data json.RawMessage) error {
	var payload messaging.LowOPKEventData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode key_bundle.opk.low data: %w", err)
	}
	if payload.UserID == "" || payload.DeviceID == "" {
		slog.WarnContext(ctx, "signal-keys.events: malformed opk.low payload; skipping",
			"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
			"component", component,
			"envelope_id", envelopeID,
		)
		return errors.New("signal-keys.events: missing userId or deviceId")
	}

	slog.InfoContext(ctx, "signal-keys.events: key_bundle.opk.low consumed",
		"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
		"component", component,
		"envelope_id", envelopeID,
		"user_id", payload.UserID,
		"device_id", payload.DeviceID,
	)

	frame := response.Success(event.DeviceOPKLow, nudgeData{Remaining: "LOW"})
	if err := h.dispatch.RouteToDevice(ctx, payload.UserID, payload.DeviceID, frame); err != nil {
		slog.ErrorContext(ctx, "signal-keys.events: opk.low route failed",
			"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
			"component", component,
			"user_id", payload.UserID,
			"device_id", payload.DeviceID,
			"err", err,
		)
		return fmt.Errorf("signal-keys.events: route to %s/%s: %w", payload.UserID, payload.DeviceID, err)
	}

	slog.InfoContext(ctx, "signal-keys.events: DEVICE_OPK_LOW routed",
		"category", "KAFKA_CONSUMER", "sub_category", "OPK_LOW",
		"component", component,
		"user_id", payload.UserID,
		"device_id", payload.DeviceID,
		"event", event.DeviceOPKLow,
	)
	return nil
}

var _ port.TopicHandler = (*Handler)(nil)
