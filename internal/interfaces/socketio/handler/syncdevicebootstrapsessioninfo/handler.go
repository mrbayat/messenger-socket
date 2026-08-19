// Package syncdevicebootstrapsessioninfo is the Socket.IO event handler for
// sync:device:bootstrap:session:info — a READ-ONLY query that returns a
// device's bootstrap-session fields to the requesting socket.
//
// Access: the requesting user's userId must own the session; non-admins may
// only read their OWN device's session, admins may read any of the user's
// device sessions. For non-admins the response also carries the acked-batch
// indices from the BootstrapDataAcked set. ALL session/Redis logic lives in
// the service; this handler is transport-only and mutates nothing.
//
// Error policy (mirrors the sibling bootstrap handlers):
//   - Client-fault (bad shape, missing session, user/device mismatch) → emit
//     a structured sync:error frame and return nil (handled).
//   - Server-fault (Redis outage) → return the error so WithErrorRecovery
//     emits the cross-cutting INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapsessioninfo

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	devicebootstrapsvc "socket-gateway-service/internal/application/service/devicebootstrap"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// codeInvalidPayload is the sync:error code emitted on every client-fault path.
const codeInvalidPayload1 = "INVALID_PAYLOAD syncdevicebootstrapsessioninfo 1"
const codeInvalidPayload2 = "INVALID_PAYLOAD syncdevicebootstrapsessioninfo 2"

// sessionInfoPayload is the inbound wire shape.
type sessionInfoPayload struct {
	DeviceID string `json:"deviceId"`
}

// sessionInfoData is the outbound response data block. AckedBatches is a
// *[]int so it is OMITTED for admins (nil) but emitted as [] for non-admins
// with an empty set (a non-nil empty slice marshals to []).
type sessionInfoData struct {
	PrimaryDeviceID    string `json:"primaryDeviceId"`
	NextBatchIndex     int    `json:"nextBatchIndex"`
	TotalBatches       int    `json:"totalBatches"`
	ChatsBatchSize     int    `json:"chatsBatchSize"`
	LastDeliveredBatch int    `json:"lastDeliveredBatch"`
	TargetDeviceID     string `json:"targetDeviceId"`
	Status             string `json:"status"`
	AckedBatches       *[]int `json:"ackedBatches,omitempty"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}

// Handler implements handler.Registrar for sync:device:bootstrap:session:info.
type Handler struct {
	bootstrap devicebootstrapsvc.BootstrapService
	dispatch  dispatcher.Dispatcher
	errors    domainsocketio.SocketErrorResponder
	sessions  socketsession.SocketSessionStore
}

// NewHandler wires the handler.
func NewHandler(
	bootstrap devicebootstrapsvc.BootstrapService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{bootstrap: bootstrap, dispatch: dispatch, errors: errors, sessions: sessions}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.SyncDeviceBootstrapSessionInfo }

// Bind installs the listener on s. WithErrorRecovery translates a panic /
// unexpected non-nil return into INTERNAL_SERVER_ERROR.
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

// handle runs the read-only session-info query. The requesting user's
// identity (userId, deviceId, admin) comes from the AUTHENTICATED socket
// session. Returns nil for every HANDLED outcome; non-nil only for infra
// failures.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive silent return.
		return nil
	}
	payload, ok := decode(args)
	if !ok || payload.DeviceID == "" {
		h.emitError(ctx, socketID, codeInvalidPayload1)
		return nil
	}

	isAdmin := socketsession.IsMobile(session.Role)
	sess, valid, err := h.bootstrap.SessionInfo(ctx, payload.DeviceID, session.UserID, session.DeviceID, isAdmin)
	if err != nil {
		return fmt.Errorf("sync bootstrap:session:info: %w", err)
	}
	if !valid {
		h.emitError(ctx, socketID, codeInvalidPayload2)
		return nil
	}

	data := sessionInfoData{
		PrimaryDeviceID:    sess.PrimaryDeviceID,
		NextBatchIndex:     sess.NextBatchIndex,
		TotalBatches:       sess.TotalBatches,
		ChatsBatchSize:     sess.ChatsBatchSize,
		LastDeliveredBatch: sess.LastDeliveredBatch,
		TargetDeviceID:     payload.DeviceID,
		Status:             sess.Status, // e.g. pending / in_progress / completed
	}
	// Non-admins additionally get the acked-batch list ([] when none); admins
	// omit it.
	if !isAdmin {
		acked, err := h.bootstrap.AckedBatches(ctx, sess.SessionID)
		if err != nil {
			return fmt.Errorf("sync bootstrap:session:info: %w", err)
		}
		data.AckedBatches = &acked
	}

	frame := response.Success(event.SyncDeviceBootstrapSessionInfo, data)
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:session:info: emit failed (best-effort)",
			"socket_id", socketID, "target_device_id", payload.DeviceID, "err", err)
	}
	return nil
}

// emitError sends a structured sync:error frame ({event, status, data:{code}})
// and logs + swallows any emit failure.
func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:session:info: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

// decode pulls args[0] and unmarshals it into the payload. Empty args is a
// decode failure. Supports the JSON object, string, and []byte argument
// shapes the socket library may deliver — same flexible decode as the other
// inbound handlers.
func decode(args []any) (sessionInfoPayload, bool) {
	var p sessionInfoPayload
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
