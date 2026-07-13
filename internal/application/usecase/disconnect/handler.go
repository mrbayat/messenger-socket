// Package disconnect contains the application-layer disconnect
// handler. On socket disconnect the gateway:
//
//  1. Reads the authenticated session for the socket (from the
//     per-socket SocketSessionStore populated at connect).
//  2. If absent — unauthenticated socket, never authenticated or
//     already cleaned up — returns immediately.
//  3. If present — deregisters the directed-routing session and fires
//     a fire-and-forget gRPC DeviceOffline so the presence service
//     flips the device offline.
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
// and the whole cleanup silently no-ops. Same discipline applies to
// the gRPC closure submitted to the AsyncRunner: the session fields
// are captured into local variables synchronously here, so the
// goroutine works with already-resolved strings, immune to the
// store.Delete that fires right after Handle returns.
//
// Failure policy: best-effort. Deregister and gRPC errors are
// logged + swallowed. Nothing in this flow propagates an error — the
// disconnect callback has no useful place to surface one.
package disconnect

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/adminonlinedevice"
	devicecheckpointsvc "socket-gateway-service/internal/application/service/devicecheckpoint"
	"socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/pkg/logger"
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

// Service is the concrete Handler backed by the existing project
// primitives (SocketSessionStore, directed-routing Deregister,
// AsyncRunner port, UserPresenceClient port). Stateless beyond its
// injected dependencies; safe for concurrent use across disconnect
// events.
type Service struct {
	sessions      socketsession.SocketSessionStore
	deregister    SessionDeregistrar
	async         port.AsyncRunner
	presenceCli   port.UserPresenceClient
	checkpoint    *devicecheckpointsvc.Service
	onlineDevices useronlinedevices.UserOnlineDevicesService
	adminDevices  adminonlinedevice.AdminOnlineDeviceService
}

// SessionDeregistrar is the narrow directed-routing port used on
// disconnect. *routinguc.DeregisterConnection satisfies it; tests inject
// a recording fake. There is no RoomJoiner on this path anymore.
type SessionDeregistrar interface {
	Handle(ctx context.Context, socketID routing.SocketID)
}

// NewService wires the handler from its ports. No timeout
// parameter: the AsyncRunner provides the per-task budget centrally
// via the taskCtx it hands to the submitted closure.
//
// checkpoint writes the device's currently-allocated device_seq
// to Cassandra (device_seq_checkpoint table) on every disconnect.
// Submitted to the AsyncRunner so Cassandra latency doesn't slow
// down the in-process disconnect path.
//
// onlineDevices is the gateway's Redis-backed currently-connected
// devices SET (mirror of the IDENTIFY-side AddDevice). Pruned
// synchronously inside Handle — Redis is cheap (sub-ms) so async-
// dispatching it would be overkill; failure logged + swallowed.
//
// adminDevices owns the admin-online-device key (mirror of the
// IDENTIFY-side Track). Cleared synchronously inside Handle ONLY for
// admin sessions; same best-effort discipline as onlineDevices.
func NewService(
	sessions socketsession.SocketSessionStore,
	deregister SessionDeregistrar,
	async port.AsyncRunner,
	presenceCli port.UserPresenceClient,
	checkpoint *devicecheckpointsvc.Service,
	onlineDevices useronlinedevices.UserOnlineDevicesService,
	adminDevices adminonlinedevice.AdminOnlineDeviceService,
) *Service {
	return &Service{
		sessions:      sessions,
		deregister:    deregister,
		async:         async,
		presenceCli:   presenceCli,
		checkpoint:    checkpoint,
		onlineDevices: onlineDevices,
		adminDevices:  adminDevices,
	}
}

// Handle implements Handler.Handle.
//
// Synchronous work (microseconds): one session lookup, local captures,
// DeregisterConnection. After Handle returns the installer immediately
// runs sessionStore.Delete — by which time every value the gRPC
// closure needs is already captured in its closure-locals.
//
// Empty socketID is a defensive no-op; the installer always passes
// the real socket id, but if a future caller forgets, the result
// must not be an empty-key Get.
func (s *Service) Handle(socketID string) {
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

	// Capture session fields into locals BEFORE submitting to the
	// runner. The goroutine references only these locals; even
	// though the installer is about to call sessionStore.Delete,
	// the captured strings stay valid (Go string immutability).
	userID := session.UserID
	deviceID := session.DeviceID

	logger.Info("websocket disconnect cleanup",
		"kind", "disconnect", "scope", "websocket",
		"socket_id", socketID,
		"user_id", userID, "device_id", deviceID)

	// Prune this device from the gateway's currently-connected
	// devices SET — mirror of the IDENTIFY-side AddDevice. Sync
	// (Redis is sub-ms; submitting to AsyncRunner would be
	// overkill).
	//
	// BEST-EFFORT: failure logged + swallowed; the rest of
	// disconnect cleanup MUST proceed regardless. Redis auto-
	// deletes the SET key when the last member is SREM'd —
	// no explicit cleanup needed.
	if err := s.onlineDevices.RemoveDevice(context.Background(), userID, deviceID); err != nil {
		logger.Warn("disconnect: RemoveDevice failed (best-effort; continuing cleanup)",
			"kind", "disconnect", "scope", "websocket",
			"user_id", userID, "device_id", deviceID,
			"err", err)
		// Do NOT return — the remaining cleanup steps below
		// MUST proceed.
	}

	// Admin sessions only: drop the admin-online-device key (mirror
	// of the IDENTIFY-side Track). Gated on the session role so a
	// non-admin disconnect issues no needless DELETE. Same best-
	// effort + synchronous discipline as RemoveDevice above; failure
	// logged + swallowed, cleanup continues.
	if socketsession.IsMobile(session.Role) {
		if err := s.adminDevices.Untrack(context.Background(), userID); err != nil {
			logger.Warn("disconnect: admin Untrack failed (best-effort; continuing cleanup)",
				"kind", "disconnect", "scope", "websocket",
				"user_id", userID, "device_id", deviceID,
				"err", err)
		}
	}

	// Directed-routing deregister (fenced compare-and-delete). Best-
	// effort: errors are logged inside the use case; TTL/reaper are
	// the safety net. Replaces the old RoomJoiner.Leave calls.
	s.deregister.Handle(context.Background(), routing.SocketID(socketID))

	// Submit the device_seq checkpoint upsert to the bounded async
	// pool. Best-effort: failures are logged inside the service +
	// swallowed. Decoupled from the gRPC DeviceOffline below so
	// one transient backend blip can't cascade through the other
	// — independent submissions, independent goroutines, independent
	// taskCtxs.
	checkpoint := s.checkpoint
	s.async.Run(func(taskCtx context.Context) {
		checkpoint.Checkpoint(taskCtx, deviceID)
	})

	// Submit the gRPC DeviceOffline call to the bounded async pool.
	// The closure parameter taskCtx is the runner's per-task
	// context (background-derived, bounded by the runner's
	// configured timeout). The handler's ctx MUST NOT be
	// captured into the closure — the disconnect callback's
	// lifetime is short; the gRPC call outlives it.
	cli := s.presenceCli
	s.async.Run(func(taskCtx context.Context) {
		req := presence.DeviceOfflineRequest{
			UserID:   userID,
			DeviceID: deviceID,
		}
		if _, err := cli.DeviceOffline(taskCtx, req); err != nil {
			// TODO(observability): structured log + metric
			// (gRPC code label). The presence service will
			// time the device out independently if the call
			// never lands; no retry policy at this layer.
			logger.Warn("disconnect: gRPC DeviceOffline failed",
				"kind", "disconnect", "scope", "websocket",
				"user_id", userID, "device_id", deviceID,
				"err", err)
			return
		}
		logger.Info("disconnect: gRPC DeviceOffline ok",
			"kind", "disconnect", "scope", "websocket",
			"user_id", userID, "device_id", deviceID)
	})
}

// Compile-time assertion: Service satisfies the Handler interface.
var _ Handler = (*Service)(nil)
