// Package sessionlogout is the application-layer fan-out for
// SESSION_LOGOUT. The usersessionslogoutrequested Kafka handler
// decodes and validates the envelope and calls FanOut; this package
// fans one substrate event per listed device (device_seq +
// DeviceEventStore persist + RouteToDevice) and then
// user:update:devices to presence subscribers of that user.
//
// Onion: depends on EventDispatcher, DevicesChangedFanOut, and
// domain types. Kafka topic names never reach this package.
package sessionlogout

import (
	"context"
	"strings"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/session"
	"socket-gateway-service/internal/domain/userdevice"
)

// DeviceEventDispatcher is the substrate dispatch surface this
// package needs. *eventdispatcher.Service is the production
// implementation.
type DeviceEventDispatcher interface {
	DispatchToDevices(ctx context.Context, deviceIDs []string, eventType deviceevent.EventType, payloadBuilders map[string]eventdispatcher.PayloadBuilder, options *eventdispatcher.DispatchOptions) error
}

// Service is the canonical session.LogoutFanOut implementation.
type Service struct {
	dispatcher DeviceEventDispatcher
	devices    userdevice.DevicesChangedFanOut
}

// NewService wires logout delivery through the device-event
// substrate and the devices-changed nudge (subscribers of the
// logged-out user's presence).
func NewService(dispatcher DeviceEventDispatcher, devices userdevice.DevicesChangedFanOut) *Service {
	return &Service{dispatcher: dispatcher, devices: devices}
}

// FanOut emits SESSION_LOGOUT to each listed device of userID via
// the substrate, then user:update:devices {userId} to that user's
// live sessions and presence subscribers (same DevicesChangedFanOut
// path as user.devices.changed). Blank device IDs are skipped.
// Substrate per-device failures are isolated inside EventDispatcher.
func (s *Service) FanOut(ctx context.Context, userID string, devices []string) {
	deviceIDs := make([]string, 0, len(devices))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(devices))
	for _, deviceID := range devices {
		deviceID = strings.TrimSpace(deviceID)
		if deviceID == "" {
			continue
		}
		if _, dup := builders[deviceID]; dup {
			continue
		}
		deviceIDs = append(deviceIDs, deviceID)
		builders[deviceID] = func() any {
			return deviceevent.SessionLogoutPayload{}
		}
	}

	if len(deviceIDs) > 0 {
		_ = s.dispatcher.DispatchToDevices(
			ctx,
			deviceIDs,
			deviceevent.EventTypeSessionLogout,
			builders,
			&eventdispatcher.DispatchOptions{
				Transformer:   toSessionLogoutWirePayload,
				DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, userID),
			},
		)
	}

	s.devices.FanOut(ctx, userID)
}

var _ session.LogoutFanOut = (*Service)(nil)
var _ DeviceEventDispatcher = (*eventdispatcher.Service)(nil)
