// Package syncdevicebootstrapdataack is the Socket.IO event handler for
// sync:device:bootstrap:data:ack — the WEB client acknowledging that it
// received a relayed batch (sync:device:bootstrap:data). PHASE 1 ONLY:
// validate → session/device check → race-safe Redis dedup-set add → ack
// the sender socket. No later-phase behavior.
//
// The session is resolved directly by the AUTHENTICATED socket's deviceId
// (the web device — which IS the session's Redis key); the service then
// confirms the payload's sessionId matches. ALL session-state + Redis logic
// lives in the service; this handler is transport-only.
//
// Error policy (mirrors the sibling bootstrap handlers):
//   - Client-fault (bad shape, missing/mismatched session, device mismatch)
//     → emit a structured sync:error frame and return nil (handled).
//   - Server-fault (Redis outage) → return the error so WithErrorRecovery
//     emits the cross-cutting INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapdataack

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

// codeInvalidPayload is the sync:error code emitted on every client-fault
// path (bad shape AND failed session/device validation).
const codeInvalidPayload = "INVALID_PAYLOAD syncdevicebootstrapaccepted"

// dataAckPayload is the inbound wire shape. BatchIndex is a *int so a MISSING
// field (nil) is distinguishable from a legitimate 0 — the spec requires it
// present and non-negative.
type dataAckPayload struct {
	SessionID  string `json:"sessionId"`
	BatchIndex *int   `json:"batchIndex"`
}

// dataAckData is the data block of the outbound sync:device:bootstrap:data:ack
// frame echoed back to the sender (rides inside the standard {event, status,
// data} envelope). isLastBatch is true once the count of distinct acked
// batches equals the session's totalBatches.
type dataAckData struct {
	SessionID   string `json:"sessionId"`
	BatchIndex  int    `json:"batchIndex"`
	IsLastBatch bool   `json:"isLastBatch"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}

// Handler implements handler.Registrar for sync:device:bootstrap:data:ack.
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
func (Handler) Event() string { return event.SyncDeviceBootstrapDataAck }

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

// handle runs the Phase 1 data-ack flow. The web device's deviceId comes from
// the AUTHENTICATED socket session (never the payload) — the service enforces
// it equals the session's deviceId. Returns nil for every HANDLED outcome;
// non-nil only for genuinely unexpected infra failures.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive silent return.
		return nil
	}

	// Step 1 — input validation.
	payload, ok := decode(args)
	if !ok || payload.SessionID == "" || payload.BatchIndex == nil || *payload.BatchIndex < 0 {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	// Steps 2 + 3 — session/device check + race-safe dedup-set add. The
	// service also computes isLastBatch (acked-set cardinality == totalBatches).
	newlyAdded, isLastBatch, valid, err := h.bootstrap.AckDataDelivered(ctx, session.DeviceID, payload.SessionID, *payload.BatchIndex)
	if err != nil {
		// Infrastructure failure → INTERNAL_SERVER_ERROR via WithErrorRecovery.
		return fmt.Errorf("sync bootstrap:data:ack: %w", err)
	}
	if !valid {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	// Phase 1 acks regardless of whether the index was newly added; later
	// phases will branch on newlyAdded (first-delivery vs. duplicate).
	_ = newlyAdded

	// Step 4 — ack the sender socket (Phase 2: with isLastBatch).
	h.emitAck(ctx, socketID, payload.SessionID, *payload.BatchIndex, isLastBatch)
	return nil
}

// emitAck echoes sync:device:bootstrap:data:ack {sessionId, batchIndex,
// isLastBatch} back to the SENDER socket. Best-effort: a failed emit is
// logged, not surfaced.
func (h *Handler) emitAck(ctx context.Context, socketID, sessionID string, batchIndex int, isLastBatch bool) {
	frame := response.Success(event.SyncDeviceBootstrapDataAck, dataAckData{
		SessionID:   sessionID,
		BatchIndex:  batchIndex,
		IsLastBatch: isLastBatch,
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:data:ack: ack emit failed (best-effort)",
			"socket_id", socketID, "session_id", sessionID, "batch_index", batchIndex, "err", err)
	}
}

// emitError sends a structured sync:error frame ({event, status, data:{code}})
// and logs + swallows any emit failure.
func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:data:ack: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

// decode pulls args[0] and unmarshals it into the payload. Empty args is a
// decode failure. Supports the JSON object, string, and []byte argument
// shapes the socket library may deliver — same flexible decode as the other
// inbound handlers.
func decode(args []any) (dataAckPayload, bool) {
	var p dataAckPayload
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
