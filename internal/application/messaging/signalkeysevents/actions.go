package signalkeysevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/userdevice"
)

func (h *Handler) handleDeviceAdded(ctx context.Context, _ string, data json.RawMessage) error {
	var payload messaging.UserDeviceAddedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.device.added data: %w", err)
	}
	fmt.Println("handleDeviceAdded", payload)

	ownerID := strings.TrimSpace(payload.UserID)
	if ownerID == "" {
		return errors.New("signal-keys.events: missing userId")
	}

	frame := response.Success(event.UserUpdateDevices, userdevice.DevicesChangedData{UserID: ownerID})
	_ = h.dispatch.RouteToUser(ctx, ownerID, frame)

	subs, err := h.presence.Subscribers(ctx, ownerID)
	if err == nil {
		for _, sub := range subs {
			if sub.UserID == "" || sub.DeviceID == "" || sub.UserID == ownerID {
				continue
			}
			_ = h.dispatch.RouteToDevice(ctx, sub.UserID, sub.DeviceID, frame)
		}
	}
	return nil
}

func (h *Handler) handleDeviceRemoved(ctx context.Context, _ string, data json.RawMessage) error {
	var payload messaging.UserDeviceRemovedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.device.removed data: %w", err)
	}
	fmt.Println("handleDeviceRemoved", payload)
	userID, devices, err := messaging.NormalizeSingleDeviceLogout(payload.UserID, payload.DeviceID)
	if err != nil {
		return fmt.Errorf("signal-keys.events: %w", err)
	}

	if err := h.logout.FanOut(ctx, userID, devices); err != nil {
		return fmt.Errorf("signal-keys.events: %w", err)
	}
	return nil
}

func (h *Handler) handleUserDeleted(ctx context.Context, _ string, data json.RawMessage) error {
	var payload messaging.UserDeletedData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode user.deleted data: %w", err)
	}
	fmt.Println("handleUserDeleted", payload)
	if payload.UserID == "" {
		return errors.New("signal-keys.events: missing userId")
	}

	if err := h.logout.FanOut(ctx, payload.UserID, payload.DeviceIDs); err != nil {
		return fmt.Errorf("signal-keys.events: %w", err)
	}
	return nil
}

type nudgeData struct {
	Remaining string `json:"remaining"`
}

func (h *Handler) handleOPKLow(ctx context.Context, _ string, data json.RawMessage) error {
	var payload messaging.LowOPKEventData
	if err := json.Unmarshal(data, &payload); err != nil {
		return fmt.Errorf("signal-keys.events: decode key_bundle.opk.low data: %w", err)
	}
	fmt.Println("handleOPKLow", payload)
	if payload.UserID == "" || payload.DeviceID == "" {
		return errors.New("signal-keys.events: missing userId or deviceId")
	}

	frame := response.Success(event.DeviceOPKLow, nudgeData{Remaining: "LOW"})
	if err := h.dispatch.RouteToDevice(ctx, payload.UserID, payload.DeviceID, frame); err != nil {
		return fmt.Errorf("signal-keys.events: route to %s/%s: %w", payload.UserID, payload.DeviceID, err)
	}
	return nil
}
