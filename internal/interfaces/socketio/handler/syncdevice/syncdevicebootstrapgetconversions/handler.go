// Package syncdevicebootstrapgetconversions is the Socket.IO event handler
// for sync:device:bootstrap:get:conversions — a READ-ONLY query that returns
// one persisted bootstrap batch to the requesting web socket.
//
// Session and batch state live in device-sync-service (reached through
// port.DeviceSyncClient). This handler is transport-only: decode + validate
// the payload, reject admin devices, call GetConversations, and emit the
// ack (or a sync:error). Conversations and clientState arrive as separate
// JSON documents from the service.
//
// Error policy:
//   - Client-fault (bad shape, admin device, missing/mismatched session,
//     wrong status, missing batch) → emit a structured sync:error frame
//     and return nil (handled).
//   - Anything else (transport failure) → return the error so
//     WithErrorRecovery emits the cross-cutting INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapgetconversions

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

const (
	codeAdminNotAllowed = "ADMIN_NOT_ALLOWED"
	codeInvalidPayload  = "INVALID_PAYLOAD"
)

type Handler struct {
	deviceSync port.DeviceSyncClient
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

func NewHandler(
	deviceSync port.DeviceSyncClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		deviceSync: deviceSync,
		dispatch:   dispatch,
		errors:     errors,
		sessions:   sessions,
	}
}

func (Handler) Event() string { return event.SyncDeviceBootstrapGetConversions }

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

func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}

	payload, ok := decode(args)
	if !ok {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	if err := payload.validate(); err != nil {
		slog.Warn("sync bootstrap:get:conversions: invalid payload",
			"socket_id", socketID, "err", err)
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}

	if socketsession.IsMobile(session.Role) {
		h.emitError(ctx, socketID, codeAdminNotAllowed)
		return nil
	}

	// batchIndex is validated non-nil, non-negative and within int32
	// above, so the deref and the conversion are safe. IsMobile is false
	// because the admin gate above already rejected mobile callers.
	resp, err := h.deviceSync.GetConversations(ctx, devicesync.GetConversationsRequest{
		SessionID:      payload.SessionID,
		CallerUserID:   session.UserID,
		CallerDeviceID: session.DeviceID,
		BatchIndex:     int32(*payload.BatchIndex),
		IsMobile:       false,
	})
	if err != nil {
		if errors.Is(err, devicesync.ErrAdminNotAllowed) {
			h.emitError(ctx, socketID, codeAdminNotAllowed)
			return nil
		}
		if isInvalidPayload(err) {
			h.emitError(ctx, socketID, codeInvalidPayload)
			return nil
		}
		return fmt.Errorf("sync bootstrap:get:conversions: %w", err)
	}

	data := conversionsData{
		SessionID:     payload.SessionID,
		BatchIndex:    *payload.BatchIndex,
		Conversations: json.RawMessage(resp.Conversations),
	}
	if len(resp.Conversations) == 0 {
		data.Conversations = json.RawMessage("[]")
	}
	if len(resp.ClientState) > 0 {
		data.ClientState = json.RawMessage(resp.ClientState)
	}

	frame := response.Success(event.SyncDeviceBootstrapGetConversionsAck, data)
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:get:conversions: emit failed (best-effort)",
			"socket_id", socketID, "session_id", payload.SessionID, "batch_index", *payload.BatchIndex, "err", err)
	}
	return nil
}

func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:get:conversions: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

func isInvalidPayload(err error) bool {
	var validationErr *devicesync.ValidationError
	if errors.As(err, &validationErr) {
		return true
	}
	for _, sentinel := range invalidPayloadSentinels {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

var invalidPayloadSentinels = []error{
	devicesync.ErrSessionNotFound,
	devicesync.ErrSessionMismatch,
	devicesync.ErrSessionNotInProgress,
	devicesync.ErrBatchNotFound,
}

func decode(args []any) (getConversionsPayload, bool) {
	var p getConversionsPayload
	if len(args) == 0 || args[0] == nil {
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
