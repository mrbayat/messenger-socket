// Package chatjoin is the application-layer orchestration for the
// CHAT_JOIN socket event. It composes:
//
//   - PresenceSubscriber       — receiver presence subscription (async)
//   - Dispatcher               — local ACK emit (directed-routing facade)
//   - AsyncRunner              — fire-and-forget background scheduling
//   - UserDeviceQueryService   — receiver's device list for the ack
//
// REMOVED: RoomJoiner / DirectChat room join — DirectChat rooms were
// never emitted to (typing uses UserPersonal / Route(user)).
//
// REMOVED: PresenceResolver. The presence snapshot that was its
// only consumer was stripped from ChatJoinAckData; clients now
// subscribe to the dedicated user:presence:update channel for
// streaming partner-presence updates. The embedded snapshot was
// stale by the time the partner's status next flipped.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chatjoin

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatevent"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// UseCase is the interface the handler depends on. Keeping it as an
// interface lets tests inject a stub without spinning up Socket.IO.
type UseCase interface {
	// Handle runs the full CHAT_JOIN flow for one inbound event,
	// emitting CHAT_JOIN_ACK to the originating socket and scheduling
	// fire-and-forget background work. It MUST NOT block on the
	// background ops — the WebSocket goroutine returns as soon as the
	// ACK is on the send buffer.
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	presence    presencesubscribersvc.PresenceSubscriber
	dispatch    dispatcher.Dispatcher
	async       port.AsyncRunner
	errors      domainsocketio.SocketErrorResponder
	sessions    socketsession.SocketSessionStore
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires the use case from its ports.
//
// userDevices fetches the receiver's registered device list which
// goes into ChatJoinAckData.Devices. Best-effort: device-lookup
// failure degrades to an empty list + log warn rather than failing
// CHAT_JOIN_ACK (the device list is informational; the chat-join
// itself is the primary success signal).
func NewService(
	presence presencesubscribersvc.PresenceSubscriber,
	dispatch dispatcher.Dispatcher,
	async port.AsyncRunner,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{
		presence:    presence,
		dispatch:    dispatch,
		async:       async,
		errors:      errors,
		sessions:    sessions,
		userDevices: userDevices,
	}
}

// Handle runs the full flow:
//
//  1. Validate → return Error ACK on failure (no I/O).
//  2. Reject GROUP/CHANNEL → Error ACK.
//  3. Fetch the receiver's device list via UserDeviceQueryService
//     (best-effort — Redis-transport failure degrades to []).
//  4. Emit ACK with the device list (Dispatcher.EmitLocal).
//  5. Schedule the presence Subscribe via AsyncRunner (fire-and-forget).
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	// Identity comes from the per-socket session store, populated
	// by connect-time auth and validated by the auth middleware on every
	// event. If we're here, auth passed → the store HAS an entry
	// — the defensive `!ok` branch covers the disconnect-cleanup
	// race (extremely rare; treat as silent no-op to avoid a
	// double-ACCESS_DENIED with the middleware).
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}

	// Validation failures are CLIENT-side bugs → BAD_REQUEST. The
	// validator's err carries the per-field reason for server-side
	// observability but never reaches the wire.
	//
	if err := req.Validate(); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", event.ChatJoin),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("chatjoin"),
		)
		return s.errors.EmitBadRequest(ctx, socketID)
	}
	// Unsupported chat type is also a CLIENT-side bug — they sent a
	// chat type this gateway does not handle → BAD_REQUEST.
	if req.ChatType != chat.ChatTypeDirect {
		slog.WarnContext(ctx, "bad request: unsupported chat type",
			slog.String("event", event.ChatJoin),
			slog.String("socket_id", socketID),
			slog.String("chat_type", string(req.ChatType)),
			logkit.Component("chatjoin"),
		)
		return s.errors.EmitBadRequest(ctx, socketID)
	}

	// (DirectChat room join removed — rooms were never emitted to.)

	// Receiver's device list — informational augmentation of the
	// ack. Fetched synchronously because it ships INSIDE the ack
	// payload; the request can't return without it being resolved
	// (or degraded to empty).
	//
	// The device queries internally tolerate gRPC failure / zero-
	// device user (resolves to []), so the only error path here is
	// a Redis-transport failure. Treat that as best-effort —
	// degrade to an empty list + log warn rather than failing the
	// chat-join. Same discipline as IDENTIFY_ACK's device list:
	// the chat-join itself is the primary success signal; the
	// device list is augmentation.
	devices, devErr := s.receiverDeviceIDs(ctx, session, req.ReceiverID)
	if devErr != nil {
		slog.Warn("chat-join: receiver device list fetch failed; degrading CHAT_JOIN_ACK to empty devices",
			"receiver_id", req.ReceiverID,
			"chat_id", req.ChatID,
			"err", devErr,
		)
		devices = []string{}
	}
	if devices == nil {
		// Normalise to non-nil so the wire field is always [],
		// never null — clients can rely on the array's presence.
		devices = []string{}
	}

	ackData := chatevent.ChatJoinAckData{
		ChatID:   req.ChatID,
		UserID:   req.ReceiverID,
		ChatType: req.ChatType,
		Devices:  devices,
	}

	if err := s.dispatch.EmitLocal(ctx, socketID, response.Success(event.ChatJoinAck, ackData)); err != nil {
		return err
	}

	// Presence subscription. HSET the subscriber device→user into
	// presence:subs:{watchedUserID} with a 1h TTL, on the bounded
	// async pool so it never blocks CHAT_JOIN_ACK. The runner's
	// detached, time-boxed context and panic recovery mean a presence
	// failure can neither cancel prematurely nor crash the flow; we log it
	// best-effort. ReceiverID is non-empty here (the DIRECT-only gate +
	// Validate above guarantee it).
	watchedUserID := req.ReceiverID
	subscriberDeviceID := session.DeviceID
	subscriberUserID := session.UserID
	s.async.Run(func(asyncCtx context.Context) {
		if err := s.presence.Subscribe(asyncCtx, watchedUserID, subscriberDeviceID, subscriberUserID); err != nil {
			slog.Warn("chat-join: presence subscribe failed (best-effort)",
				"watched_user_id", watchedUserID,
				"subscriber_device_id", subscriberDeviceID,
				"subscriber_user_id", subscriberUserID,
				"err", err)
		}
	})

	return nil
}

// isSelfChat reports whether the requester joined their own chat.
func isSelfChat(session socketsession.UserSessionData, receiverID string) bool {
	return receiverID == session.UserID
}

// receiverDeviceIDs resolves the receiver's devices for the ack. In a self
// chat the requesting device is excluded, so the list holds only the
// user's other devices.
func (s *Service) receiverDeviceIDs(ctx context.Context, session socketsession.UserSessionData, receiverID string) ([]string, error) {
	if isSelfChat(session, receiverID) {
		return s.userDevices.GetOtherUserDeviceIDs(ctx, receiverID, session.DeviceID)
	}
	return s.userDevices.GetUserDeviceIDs(ctx, receiverID)
}
