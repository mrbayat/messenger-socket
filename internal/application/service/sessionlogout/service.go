// Package sessionlogout is the application-layer fan-out for
// SESSION_LOGOUT. The usersessionslogoutrequested Kafka handler
// decodes and validates the envelope and calls FanOut; this package
// owns per-device RouteToDevice for SESSION_LOGOUT and then
// user:update:devices to presence subscribers of that user.
//
// Onion: depends on Dispatcher, DevicesChangedFanOut, and domain
// types. Kafka topic names never reach this package.
package sessionlogout

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/session"
	"socket-gateway-service/internal/domain/userdevice"
)

// Service is the canonical session.LogoutFanOut implementation.
type Service struct {
	dispatch dispatcher.Dispatcher
	devices  userdevice.DevicesChangedFanOut
}

// NewService wires logout delivery and the devices-changed nudge
// (subscribers of the logged-out user's presence).
func NewService(dispatch dispatcher.Dispatcher, devices userdevice.DevicesChangedFanOut) *Service {
	return &Service{dispatch: dispatch, devices: devices}
}

// FanOut emits SESSION_LOGOUT to each device of userID, then
// user:update:devices {userId} to that user's live sessions and
// presence subscribers (same DevicesChangedFanOut path as
// user.devices.changed). Per-device route failures log and continue.
func (s *Service) FanOut(ctx context.Context, userID string, devices []string) {
	payload := response.SuccessEmpty(event.SessionLogout)
	for _, deviceID := range devices {
		if err := s.dispatch.RouteToDevice(ctx, userID, deviceID, payload); err != nil {
			slog.Error("session logout fan-out: route failed for device; continuing",
				"category", "KAFKA_CONSUMER", "sub_category", "SESSION_LOGOUT",
				"user_id", userID,
				"device_id", deviceID,
				"err", err,
			)
			continue
		}
	}

	s.devices.FanOut(ctx, userID)
}

var _ session.LogoutFanOut = (*Service)(nil)
