// Package disconnect contains the application-layer disconnect
// handler. On socket disconnect the gateway:
//
//  1. Reads the authenticated session for the socket (from the
//     per-socket SocketSessionStore populated at connect).
//  2. If absent — unauthenticated socket, never authenticated or
//     already cleaned up — returns immediately.
//  3. If present — deregisters the directed-routing session and,
//     when session.Active is true, publishes a device-offline event
//     on NATS so the presence service flips the device offline.
//     Background keep-alive sockets (Active=false) skip the presence
//     publish because they were never marked online.
//
// Lifecycle ordering (enforced at the call site in
// internal/interfaces/socketio/handler/registrar.go):
//
//	s.On("disconnect", ...) {
//	    disconnectHandler.Handle(socketID)  // reads the session
//	    sessionStore.Delete(socketID)       // erases it
//	}
//
// Handle MUST run BEFORE Delete — otherwise Get returns (zero, false)
// and the whole cleanup silently no-ops.
//
// Failure policy: best-effort. Deregister and NATS publish errors are
// logged + swallowed. Nothing in this flow propagates an error — the
// disconnect callback has no useful place to surface one.
package disconnect

import (
	"context"
	"encoding/json"
	"github.com/matfagroup/otelkit/logkit"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/adminonlinedevice"
	devicecheckpointsvc "socket-gateway-service/internal/application/service/devicecheckpoint"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
)

// Handler is the application-side abstraction for the socket
// disconnect cleanup. The installer depends on this interface so
// future variations (no-op for tests, policy-gated wrapper, …) plug
// in without changing the installer.
type Handler interface {
	// Handle runs the cleanup for a disconnected socket. Returns
	// nothing: the disconnect callback has no useful place to
	// surface failures, so the implementation logs and swallows
	// every error internally.
	Handle(socketID string)
}

// DeviceOfflineSubject is the NATS subject used to publish device-
// offline events on disconnect. Typed at the composition root from
// NATS_SUBJECT_DEVICE_OFFLINE so this package never imports config.
type DeviceOfflineSubject string

// Service is the concrete Handler backed by the existing project
// primitives (SocketSessionStore, directed-routing Deregister,
// AsyncRunner port, NATS Publisher). Stateless beyond its injected
// dependencies; safe for concurrent use across disconnect events.
type Service struct {
	sessions       socketsession.SocketSessionStore
	deregister     SessionDeregistrar
	async          port.AsyncRunner
	publisher      port.Publisher
	offlineSubject DeviceOfflineSubject
	checkpoint   *devicecheckpointsvc.Service
	adminDevices adminonlinedevice.AdminOnlineDeviceService
}

// SessionDeregistrar is the narrow directed-routing port used on
// disconnect. *routinguc.DeregisterConnection satisfies it; tests inject
// a recording fake. There is no RoomJoiner on this path anymore.
type SessionDeregistrar interface {
	Handle(ctx context.Context, socketID routing.SocketID)
}

// NewService wires the handler from its ports. No timeout
// parameter: the AsyncRunner provides the per-task budget centrally
// via the taskCtx it hands to the submitted closure (checkpoint only).
//
// checkpoint publishes the device's currently-allocated device_seq
// to Kafka topic device-check-point (key = deviceId) on every
// disconnect. Submitted to the AsyncRunner so publish latency
// doesn't slow down the in-process disconnect path.
//
// adminDevices owns the admin-online-device key (mirror of the
// IDENTIFY-side Track). Cleared synchronously inside Handle ONLY for
// admin sessions; failure is logged and swallowed.
func NewService(
	sessions socketsession.SocketSessionStore,
	deregister SessionDeregistrar,
	async port.AsyncRunner,
	publisher port.Publisher,
	offlineSubject DeviceOfflineSubject,
	checkpoint *devicecheckpointsvc.Service,
	adminDevices adminonlinedevice.AdminOnlineDeviceService,
) *Service {
	return &Service{
		sessions:       sessions,
		deregister:     deregister,
		async:          async,
		publisher:      publisher,
		offlineSubject: offlineSubject,
		checkpoint:     checkpoint,
		adminDevices:   adminDevices,
	}
}

// Handle implements Handler.Handle.
//
// Synchronous work: session lookup, local captures, admin untrack,
// DeregisterConnection, NATS device-offline publish.
// Checkpoint publish stays on the AsyncRunner (Kafka latency).
//
// Empty socketID is a defensive no-op; the installer always passes
// the real socket id, but if a future caller forgets, the result
// must not be an empty-key Get.
func (s *Service) Handle(socketID string) {
	ctx := context.Background()
	if socketID == "" {
		return
	}

	session, ok := s.sessions.Get(socketID)
	if !ok {
		// Unauthenticated disconnect (the socket never authenticated,
		// or it disconnected before reaching auth). Normal
		// traffic — emit NO log to keep the disconnect path quiet.
		return
	}

	userID := session.UserID
	deviceID := session.DeviceID
	platform := session.Platform

	slog.InfoContext(ctx, "websocket disconnect cleanup",
		logkit.UserID(userID),
		slog.String("kind", "disconnect"), slog.String("scope", "websocket"),
		slog.String("socket_id", socketID), slog.String("device_id", deviceID),
		logkit.Component("disconnect"))

	// Admin sessions only: drop the admin-online-device key (mirror
	// of the IDENTIFY-side Track). Gated on the session role so a
	// non-admin disconnect issues no needless DELETE. Best-effort:
	// failure is logged and swallowed, cleanup continues.
	if socketsession.IsMobile(session.Role) {
		if err := s.adminDevices.Untrack(ctx, userID); err != nil {
			logkit.Error(ctx, "disconnect: admin Untrack failed (best-effort; continuing cleanup)", err,
				logkit.UserID(userID),
				slog.String("kind", "disconnect"), slog.String("scope", "websocket"),
				slog.String("device_id", deviceID),
				logkit.Component("disconnect"))
		}
	}

	// Directed-routing deregister (fenced compare-and-delete). Best-
	// effort: errors are logged inside the use case; TTL/reaper are
	// the safety net. Replaces the old RoomJoiner.Leave calls.
	s.deregister.Handle(ctx, routing.SocketID(socketID))

	// Submit the device_seq checkpoint publish to the bounded async
	// runner so Kafka SyncProducer latency cannot stall the
	// disconnect path. Best-effort: failures are logged inside the
	// service + swallowed. Independent from the NATS offline publish
	// below.
	checkpoint := s.checkpoint
	s.async.Run(func(taskCtx context.Context) {
		checkpoint.Checkpoint(taskCtx, deviceID)
	})

	// Publish device-offline on NATS only when the device was
	// presence-visible (Active). A background keep-alive socket was
	// never published as online, so emitting offline would be a
	// no-op at best and a spurious PRESENCE_UPDATE at worst.
	// Best-effort: failures logged + swallowed; presence will time
	// the device out independently if the message never lands.
	if !session.Active {
		return
	}
	payload, err := json.Marshal(presence.DeviceOffline{
		UserID:   userID,
		DeviceID: deviceID,
		Platform: platform,
	})
	if err != nil {
		logkit.Error(ctx, "disconnect: marshal device-offline failed", err,
			logkit.UserID(userID),
			slog.String("kind", "disconnect"), slog.String("scope", "websocket"),
			slog.String("device_id", deviceID),
			logkit.Component("disconnect"))
		return
	}
	if err := s.publisher.Publish(ctx, string(s.offlineSubject), payload); err != nil {
		// TODO(observability): structured log + metric.
		logkit.Error(ctx, "disconnect: nats device-offline publish failed", err,
			logkit.UserID(userID),
			slog.String("kind", "disconnect"), slog.String("scope", "websocket"),
			slog.String("subject", string(s.offlineSubject)), slog.String("device_id", deviceID),
			logkit.Component("disconnect"))
		return
	}
	slog.InfoContext(ctx, "disconnect: nats device-offline published",
		logkit.UserID(userID),
		slog.String("kind", "disconnect"), slog.String("scope", "websocket"),
		slog.String("subject", string(s.offlineSubject)), slog.String("device_id", deviceID),
		logkit.Component("disconnect"))
}

// Compile-time assertion: Service satisfies the Handler interface.
var _ Handler = (*Service)(nil)
