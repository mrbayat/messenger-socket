// Package devicesyncnext is the Socket.IO event handler for
// DEVICE_SYNC_NEXT — the client's "give me the next page of
// replay" request during a SYNCING window.
//
// Pure pagination driver: validate the inbound cursor, resolve
// the authenticated device, delegate to DeviceSyncService.
// EmitNextBatch. No business logic, no state mutation here — the
// sync service owns the lifecycle.
//
// Auth-gated like every other inbound event after IDENTIFY (the
// global Use middleware in handler.Install gates non-IDENTIFY
// events behind valid session lookup).
package devicesyncnext

import (
	"context"
	"encoding/json"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	devicesyncsvc "socket-gateway-service/internal/application/service/devicesync"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// DeviceSyncNextPayload is the inbound wire shape.
//
// Single field — lastDeviceEventSeq, the highest device_seq the
// client has successfully applied locally. The server reads the
// next batch from device_events WHERE device_seq >
// lastDeviceEventSeq. Server is stateless on cursor; the client is
// the source of truth.
type DeviceSyncNextPayload struct {
	LastDeviceEventSeq int64 `json:"lastDeviceEventSeq"`
}

// Handler implements handler.Registrar for DEVICE_SYNC_NEXT.
type Handler struct {
	sync     *devicesyncsvc.Service
	errors   domainsocketio.SocketErrorResponder
	sessions socketsession.SocketSessionStore
}

// NewHandler wires the handler.
func NewHandler(
	sync *devicesyncsvc.Service,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{sync: sync, errors: errors, sessions: sessions}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DeviceSyncNext }

// Bind installs the listener on s. The inner handle() method is
// wrapped by WithErrorRecovery so any panic or unexpected non-nil
// return translates into an INTERNAL_SERVER_ERROR emit to the
// originating socket.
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

// handle decodes + validates the inbound cursor, resolves the
// authenticated device, calls into the sync service.
//
// Returns nil for every HANDLED outcome (success, decode failure,
// invalid cursor, missing session). Non-nil is reserved for
// genuinely unexpected failures.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	dto, ok := decode(args)
	if !ok {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if dto.LastDeviceEventSeq < 0 {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have already rejected; defensive
		// silent return (avoid double-emitting ACCESS_DENIED).
		return nil
	}

	h.sync.EmitNextBatch(ctx, socketID, session.DeviceID, dto.LastDeviceEventSeq)
	return nil
}

// decode pulls the first argument and unmarshals it into the DTO.
// Same shape as other handlers — supports JSON objects, strings,
// or []byte.
//
// Note on the int64 wire field: clients send a JSON number. Go's
// json.Unmarshal parses into int64 directly when the target is
// int64; whole-number JS numbers up to 2^53 round-trip fine,
// which is well above realistic device_seq values for the
// foreseeable future.
func decode(args []any) (DeviceSyncNextPayload, bool) {
	var p DeviceSyncNextPayload
	if len(args) == 0 {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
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
