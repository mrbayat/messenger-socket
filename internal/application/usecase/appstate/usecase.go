// Package appstate is the application-layer use case for the
// app:state event. The client reports foreground/background
// transitions; the gateway updates session.Active and publishes
// device-online / device-offline on NATS so presence visibility
// tracks the app UI, not merely the keep-alive socket.
package appstate

import (
	"context"
	"encoding/json"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// DeviceOnlineSubject is the NATS subject for device-online publishes
// when the app enters foreground. Typed at the composition root from
// NATS_SUBJECT_DEVICE_ONLINE so this package never imports config.
type DeviceOnlineSubject string

// DeviceOfflineSubject is the NATS subject for device-offline publishes
// when the app enters background. Typed at the composition root from
// NATS_SUBJECT_DEVICE_OFFLINE so this package never imports config.
type DeviceOfflineSubject string

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	sessions       socketsession.SocketSessionStore
	dispatch       dispatcher.Dispatcher
	errors         domainsocketio.SocketErrorResponder
	publisher      port.Publisher
	onlineSubject  DeviceOnlineSubject
	offlineSubject DeviceOfflineSubject
}

// NewService wires the use case from its dependencies.
func NewService(
	sessions socketsession.SocketSessionStore,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	publisher port.Publisher,
	onlineSubject DeviceOnlineSubject,
	offlineSubject DeviceOfflineSubject,
) *Service {
	return &Service{
		sessions:       sessions,
		dispatch:       dispatch,
		errors:         errors,
		publisher:      publisher,
		onlineSubject:  onlineSubject,
		offlineSubject: offlineSubject,
	}
}

// Handle validates the transition, updates session.Active, publishes
// the matching presence event when the flag actually changed, and
// emits app:state:ack. Sequence:
//
//	validate → session lookup → SetActive → (if changed) NATS → ACK
//
// Idempotent: a duplicate foreground/background while already in that
// state skips the NATS publish (avoids spurious PRESENCE_UPDATE
// flicker) but still ACKs so the client gets confirmation.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if !req.Validate() {
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	session, ok := s.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive no-op.
		return nil
	}

	desired := req.Active()
	changed, found := s.sessions.SetActive(socketID, desired)
	if !found {
		return nil
	}

	if changed {
		if desired {
			s.publishOnline(ctx, session)
		} else {
			s.publishOffline(ctx, session)
		}
	}

	return s.dispatch.EmitLocal(ctx, socketID, response.SuccessEmpty(event.AppStateAck))
}

func (s *Service) publishOnline(ctx context.Context, session socketsession.UserSessionData) {
	payload, err := json.Marshal(presence.DeviceOnline{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		Platform: session.Platform,
	})
	if err != nil {
		slog.Warn("appstate: marshal device-online failed",
			"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
		return
	}
	if err := s.publisher.Publish(ctx, string(s.onlineSubject), payload); err != nil {
		slog.Warn("appstate: nats device-online publish failed",
			"subject", s.onlineSubject,
			"user_id", session.UserID,
			"device_id", session.DeviceID,
			"err", err)
	}
}

func (s *Service) publishOffline(ctx context.Context, session socketsession.UserSessionData) {
	payload, err := json.Marshal(presence.DeviceOffline{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		Platform: session.Platform,
	})
	if err != nil {
		slog.Warn("appstate: marshal device-offline failed",
			"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
		return
	}
	if err := s.publisher.Publish(ctx, string(s.offlineSubject), payload); err != nil {
		slog.Warn("appstate: nats device-offline publish failed",
			"subject", s.offlineSubject,
			"user_id", session.UserID,
			"device_id", session.DeviceID,
			"err", err)
	}
}

var _ UseCase = (*Service)(nil)
