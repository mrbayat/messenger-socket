// Package getuserdevices is the Socket.IO event handler for
// GET_USER_DEVICES — the client's "list ANOTHER user's registered
// devices" request after IDENTIFY. Sibling of GET_MY_DEVICES;
// THREE structural differences:
//
//   - Inbound payload carries the TARGET userId (authoritative
//     requesting identity still comes from the session).
//   - Returns ALL of the target's devices (no current-device
//     exclusion).
//   - Self-lookup is rejected with BAD_REQUEST — clients fetching
//     their own devices use GET_MY_DEVICES.
//
// The cache orchestration (EXISTS → on miss, gRPC hydrate →
// re-EXISTS → HGETALL) lives in UserDeviceQueryService and is
// reused as-is. This handler is a thin transport adapter: decode +
// validate + self-lookup check + delegate + emit.
//
// Auth: the global Use middleware in handler.Install gates this
// event behind a valid stored session. The session's userId is the
// REQUESTING identity (used only for the self-lookup comparison);
// the payload's userId is the TARGET (passed to the service).
package getuserdevices

import (
	"context"
	"encoding/json"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	getuserdevicesvalidatorsvc "socket-gateway-service/internal/application/service/getuserdevicesvalidator"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Payload is the inbound wire shape. Single field: the target
// userId. Strict-mode decoding is provided by Go's default JSON
// unmarshaling against this struct (extra fields are silently
// discarded; that matches the project's existing handlers — adding
// an "unknown field rejection" mode would be a project-wide
// convention change, out of scope here).
type Payload struct {
	UserID string `json:"userId"`
}

// AckData is the wire shape of GET_USER_DEVICES_ACK's data block.
// Empty array is a valid response (cache miss + gRPC failure, or
// zero-device target user). The response distinguishes "no devices"
// only by length — not by a separate event.
type AckData struct {
	Devices []string `json:"devices"`
}

// Handler implements socketiohandler.Registrar for GET_USER_DEVICES.
type Handler struct {
	query     userdevicequery.UserDeviceQueryService
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
	validator *getuserdevicesvalidatorsvc.Service
}

// NewHandler wires the handler.
func NewHandler(
	query userdevicequery.UserDeviceQueryService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		query:     query,
		dispatch:  dispatch,
		errors:    errors,
		sessions:  sessions,
		validator: getuserdevicesvalidatorsvc.NewService(),
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.GetUserDevices }

// Bind installs the listener on s. WithErrorRecovery translates a
// panic / non-nil return into INTERNAL_SERVER_ERROR.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		if session, ok := h.sessions.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
				return wrapped(ctx, socketID, args)
			}, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

// handle runs the full event flow in strict order:
//
//  1. Session lookup (defensive — auth middleware should have
//     gated this).
//  2. Decode + validate inbound payload.
//  3. Self-lookup rejection.
//  4. Delegate to UserDeviceQueryService.GetUserDeviceIDs.
//  5. Emit ACK.
//
// Returns nil for every handled outcome (success, decode failure,
// validation failure, self-lookup rejection, missing session);
// returns non-nil only for genuinely unexpected failures (Redis
// transport down) so WithErrorRecovery emits INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	// (1) Session — the REQUESTING identity. The auth middleware
	// guarantees this exists; the lookup is defensive belt-and-
	// braces against a future code path that bypasses the
	// middleware.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	requestingUserID := session.UserID
	if requestingUserID == "" {
		slog.Warn("get-user-devices: malformed session (missing userId)",
			"socket_id", socketID)
		_ = h.errors.EmitInternalError(ctx, socketID)
		return nil
	}

	// (2) Decode + validate.
	dto, decodeOK := decode(args)
	if !decodeOK {
		slog.WarnContext(ctx, "bad request: invalid payload",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.String("requesting_user_id", requestingUserID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := h.validator.Validate(dto.UserID); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.String("requesting_user_id", requestingUserID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	targetUserID := strings.TrimSpace(dto.UserID)

	slog.Info("get-user-devices: request received",
		"requesting_user_id", requestingUserID,
		"target_user_id", targetUserID)

	// (3) Self-lookup rejection. Clients querying their own devices
	// must use GET_MY_DEVICES. Direct case-sensitive equality —
	// userIds are opaque.
	if targetUserID == requestingUserID {
		slog.WarnContext(ctx, "bad request: self-lookup rejected",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.String("requesting_user_id", requestingUserID),
			slog.String("target_user_id", targetUserID),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// (4) Delegate to the reusable query service. The cache-miss
	// flow (EXISTS → gRPC → re-EXISTS → HGETALL) lives entirely
	// inside the service; this handler does not touch Redis or
	// the gRPC client directly.
	devices, err := h.query.GetUserDeviceIDs(ctx, targetUserID)
	if err != nil {
		// Service throws ONLY on Redis-transport failure. gRPC
		// failures and zero-device targets already resolve to
		// [] inside the service — they never reach this branch.
		// Reaching here means infrastructure is broken; return
		// the error so WithErrorRecovery emits
		// INTERNAL_SERVER_ERROR.
		return err
	}

	if devices == nil {
		devices = []string{}
	}
	slog.Info("get-user-devices: devices returned",
		"requesting_user_id", requestingUserID,
		"target_user_id", targetUserID,
		"device_count", len(devices))

	// (5) ACK on the standardized "message" channel.
	ack := response.Success(event.GetUserDevicesAck, AckData{Devices: devices})
	if err := h.dispatch.EmitLocal(ctx, socketID, ack); err != nil {
		// Socket dropped mid-flow. Log + swallow: nothing
		// actionable here. The wrapper need not re-emit on a
		// vanished socket.
		slog.Warn("get-user-devices: ack emit failed",
			"socket_id", socketID,
			"requesting_user_id", requestingUserID,
			"target_user_id", targetUserID,
			"err", err)
	}
	return nil
}

// decode pulls the first event argument and unmarshals it into the
// Payload DTO. Matches the existing decode style across handlers
// (devicesyncnext, userpresenceupdate): supports JSON object,
// string-wrapped JSON, or []byte JSON. Empty args / nil → decode
// failure (the caller treats that as BAD_REQUEST, same as a
// well-formed but content-invalid payload).
func decode(args []any) (Payload, bool) {
	var p Payload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, false
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, false
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}
