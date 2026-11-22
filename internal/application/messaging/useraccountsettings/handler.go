// Package useraccountsettings is the Kafka consumer for
// TopicUserAccountEvents (user-account.events transactional outbox).
// Actions handled today (same fan-out for both):
//
//   - user.display_name.updated
//   - user.bio.updated
//
// Each emits user:update:profile to the owner's other devices
// (excludes data.deviceId) via RouteToDevice.
//
// Profile-picture changes stay on the dedicated
// user.profile-picture.events consumer.
//
// Unknown actions are skipped (return nil) so producers can ship new
// outbox events without coordinated gateway deploys.
//
// Onion: depends on Dispatcher, UserDeviceQueryService, and domain
// types. Sarama types never reach this package —
// kafka.ConsumerRunner strips them before calling Handle.
package useraccountsettings

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
)

// Handler implements port.TopicHandler for user-account.events.
type Handler struct {
	dispatch    dispatcher.Dispatcher
	userDevices userdevicequery.UserDeviceQueryService
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	dispatch dispatcher.Dispatcher,
	userDevices userdevicequery.UserDeviceQueryService,
) *Handler {
	return &Handler{dispatch: dispatch, userDevices: userDevices}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicUserAccountEvents }

// Handle peeks Action, then dispatches to the matching sub-handler.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	raw, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		return fmt.Errorf("user-account.events: decode envelope: %w", err)
	}

	switch raw.Action {
	case messaging.ActionUserDisplayNameUpdated, messaging.ActionUserBioUpdated:
		return h.handleProfileUpdated(ctx, raw.Data)
	default:
		return nil
	}
}

func (h *Handler) handleProfileUpdated(ctx context.Context, data json.RawMessage) error {
	var payload messaging.UserAccountSettingsData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("user-account.events: decode profile data: %w", err)
	}

	if err := validateProfileUpdated(payload); err != nil {
		return err
	}

	others, err := h.otherDeviceIDs(ctx, payload.UserID, payload.DeviceID)
	if err != nil {
		return err
	}
	if len(others) == 0 {
		return nil
	}

	frame := response.Success(event.UserUpdateProfile, payload)
	for _, otherDeviceID := range others {
		if otherDeviceID == "" {
			continue
		}
		if err := h.dispatch.RouteToDevice(ctx, payload.UserID, otherDeviceID, frame); err != nil {
			return fmt.Errorf("user-account.events: route to %s/%s: %w", payload.UserID, otherDeviceID, err)
		}
	}
	return nil
}

func (h *Handler) otherDeviceIDs(ctx context.Context, userID, deviceID string) ([]string, error) {
	others, err := h.userDevices.GetOtherUserDeviceIDs(ctx, userID, deviceID)
	if err != nil {
		return nil, fmt.Errorf("user-account.events: resolve other devices: %w", err)
	}
	return others, nil
}

func validateProfileUpdated(payload messaging.UserAccountSettingsData) error {
	if payload.UserID == "" {
		return errors.New("user-account.events: missing userId")
	}
	if payload.DeviceID == "" {
		return errors.New("user-account.events: missing deviceId")
	}
	return nil
}

var _ port.TopicHandler = (*Handler)(nil)
