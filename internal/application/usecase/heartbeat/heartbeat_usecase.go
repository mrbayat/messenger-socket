// Package heartbeat is the application-layer use case for the HEARTBEAT
// event. Each use case lives in its own package so feature modules stay
// isolated from one another and from transport details.
package heartbeat

import (
	"context"
	"encoding/json"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	routingport "socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/presence"
	"socket-gateway-service/internal/domain/routing"
)

// DeviceHeartbeatSubject is the NATS subject used to publish device
// presence heartbeats. Typed at the composition root from
// NATS_SUBJECT_DEVICE_HEARTBEAT so the use case never imports config.
type DeviceHeartbeatSubject string

// UseCase orchestrates the application-level HEARTBEAT flow:
//  1. Build the standard HEARTBEAT_ACK response (response builder).
//  2. Emit it on the originating socket — synchronous, in-memory; this
//     is the fast path the client perceives.
//  3. Touch the directed-routing session TTL (batched flush).
//  4. Publish a device-heartbeat event on NATS so the presence service
//     can refresh last-seen without a synchronous gRPC round-trip on
//     the WebSocket path.
//
// Dependencies are all narrow application-layer ports — no NATS SDK,
// Socket.IO, or goroutine plumbing leaks in.
type UseCase struct {
	dispatch  dispatcher.Dispatcher
	publisher port.Publisher
	subject   DeviceHeartbeatSubject
	sessions  socketsession.SocketSessionStore
	routingHB routingport.HeartbeatManager
}

// NewUseCase wires the use case from its dependencies. The session
// store supplies the authenticated UserID / DeviceID that identify
// which device is heartbeating — those values flow into the NATS
// payload. routingHB refreshes the Connection Registry session TTL
// (TouchSession).
func NewUseCase(
	dispatch dispatcher.Dispatcher,
	publisher port.Publisher,
	subject DeviceHeartbeatSubject,
	sessions socketsession.SocketSessionStore,
	routingHB routingport.HeartbeatManager,
) *UseCase {
	return &UseCase{
		dispatch:  dispatch,
		publisher: publisher,
		subject:   subject,
		sessions:  sessions,
		routingHB: routingHB,
	}
}

// Handle runs synchronously on the WebSocket goroutine. Sequence:
//
//	emit ACK → resolve session → TouchSession → (if Active) NATS publish → return
//
// Publish failures are logged and swallowed: the client already has its
// ACK, and the next HEARTBEAT is the natural retry. A missing session
// (shouldn't happen under the auth middleware) still emits the ACK so
// keep-alive isn't broken, but skips the NATS publish rather than
// sending empty IDs.
//
// Presence publish is gated on session.Active: background keep-alive
// sockets must refresh routing TTL (TouchSession) so messages still
// deliver, but must NOT refresh last-seen / online state.
func (u *UseCase) Handle(ctx context.Context, socketID string) error {
	if err := u.dispatch.EmitLocal(ctx, socketID,
		response.SuccessEmpty(event.HeartbeatAck)); err != nil {
		return err
	}

	session, ok := u.sessions.Get(socketID)
	if !ok {
		// TODO(observability): increment a "heartbeat_session_missing"
		// counter. Auth-gated handler with no session is a bug — any
		// non-zero rate signals a middleware / lifecycle drift.
		slog.Warn("heartbeat: missing session", "socket_id", socketID)
		return nil
	}

	// TouchSession only reads SocketID from the routing.Session (buffers
	// it for the batched TTL flush). Passing a SocketID-only value avoids
	// exposing SessionTable outside the routing module.
	u.routingHB.TouchSession(routing.Session{SocketID: routing.SocketID(socketID)})

	if !session.Active {
		return nil
	}

	payload, err := json.Marshal(presence.DeviceHeartbeat{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
	})
	if err != nil {
		slog.Warn("heartbeat: marshal failed",
			"user_id", session.UserID, "device_id", session.DeviceID, "err", err)
		return nil
	}

	if err := u.publisher.Publish(ctx, string(u.subject), payload); err != nil {
		// TODO(observability): structured metric. Best-effort: swallowed
		// here; the next client HEARTBEAT is the retry.
		slog.Warn("heartbeat: nats publish failed",
			"subject", u.subject,
			"user_id", session.UserID,
			"device_id", session.DeviceID,
			"err", err)
	}
	return nil
}
