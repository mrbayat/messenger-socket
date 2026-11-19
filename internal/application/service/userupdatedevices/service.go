// Package userupdatedevices is the application-layer fan-out for
// user:update:devices. Kafka handlers decode the envelope and call
// FanOut (signalkeysevents user.device.added, and sessionlogout after SESSION_LOGOUT);
// this package owns RouteToUser for the owner and presence-subscriber
// lookup + RouteToDevice for partners watching that user.
//
// Onion: depends on Dispatcher, PresenceSubscriber, and domain types.
// Kafka topic names never reach this package.
package userupdatedevices

import (
	"context"
	"log/slog"
	"strings"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/userdevice"
)

// Service is the canonical userdevice.DevicesChangedFanOut
// implementation.
type Service struct {
	dispatch dispatcher.Dispatcher
	presence presencesubscribersvc.PresenceSubscriber
}

// NewService wires the fan-out from the directed-routing facade and
// the presence-subscriber registry.
func NewService(dispatch dispatcher.Dispatcher, presence presencesubscribersvc.PresenceSubscriber) *Service {
	return &Service{dispatch: dispatch, presence: presence}
}

// FanOut emits user:update:devices {userId} to every live session of
// userID, then to each presence subscriber (owner sessions skipped).
// Empty userID, Redis failure, or route errors are logged and
// swallowed — never an error return, never a panic.
func (s *Service) FanOut(ctx context.Context, userID string) {
	ownerID := strings.TrimSpace(userID)
	if ownerID == "" {
		slog.Warn("user:update:devices fan-out missing userId; dropping",
			"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices")
		return
	}

	payload := response.Success(event.UserUpdateDevices, userdevice.DevicesChangedData{UserID: ownerID})

	if err := s.dispatch.RouteToUser(ctx, ownerID, payload); err != nil {
		slog.Error("user:update:devices fan-out: route to owner failed",
			"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
			"user_id", ownerID, "err", err)
	}

	s.fanOutToSubscribers(ctx, ownerID, payload)
}

func (s *Service) fanOutToSubscribers(ctx context.Context, userID string, payload any) {
	subs, err := s.presence.Subscribers(ctx, userID)
	if err != nil {
		slog.Warn("user:update:devices fan-out: Subscribers lookup failed; owner already notified",
			"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
			"user_id", userID, "err", err)
		return
	}
	if len(subs) == 0 {
		return
	}

	var failed int
	for _, sub := range subs {
		if sub.UserID == "" || sub.DeviceID == "" || sub.UserID == userID {
			continue
		}
		if err := s.dispatch.RouteToDevice(ctx, sub.UserID, sub.DeviceID, payload); err != nil {
			failed++
			slog.Warn("user:update:devices fan-out: route to subscriber failed; continuing",
				"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
				"user_id", userID,
				"subscriber_user_id", sub.UserID,
				"subscriber_device_id", sub.DeviceID,
				"err", err)
		}
	}

	slog.Info("user:update:devices fan-out: subscriber fan-out completed",
		"category", "KAFKA_CONSUMER", "sub_category", "user:update:devices",
		"user_id", userID,
		"subscriber_count", len(subs),
		"failed_count", failed)
}

var _ userdevice.DevicesChangedFanOut = (*Service)(nil)
