// Package syncdevicebootstrapbatch is the Socket.IO event handler for
// sync:device:bootstrap:batch — the PRIMARY (mobile) device streaming one
// ordered batch of conversations during a bootstrap transfer (Phase 2).
//
// Pipeline (Mobile → Server → Web): validate the payload shape, delegate to
// port.DeviceSyncClient.AppendBatch (device-sync-service validates the session
// state, persists the batch, and advances the session cursor), and relay a
// batch:ack (without conversations) to the targetDeviceId WEB device via
// sync:device:bootstrap:batch:ack. ALL session-state logic lives in the
// service; this handler is transport-only. The gateway sends conversations
// and clientState as separate JSON documents; the service builds the stored
// blob.
//
// The session is resolved by targetDeviceId (the web device); the caller's
// deviceId comes from the AUTHENTICATED socket session (the mobile) and the
// service enforces caller == primaryDeviceId.
//
// Error policy:
//   - Undecodable payload → sync:error INVALID_PAYLOAD; invalid shape →
//     cancelled to the sender socket only; both return nil.
//   - Service rejection (missing/mismatched session, wrong status, non-primary
//     caller, out-of-order index, oversize batch/payload, validation) →
//     cancelled to the web device and the sender socket; returns nil.
//   - Anything else (transport failure, unexpected outcome) → cancelled to
//     the sender socket and the error is returned so WithErrorRecovery emits
//     the cross-cutting INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapbatch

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
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	syncdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice"
)

// codeInvalidPayload is the sync:error code emitted on every client-fault
// path (bad shape AND failed session-state validation). The client's job is
// to correct/abort the batch; the server never leaks WHY beyond the code.
const codeInvalidPayload = "INVALID_PAYLOAD"

// Handler implements handler.Registrar for sync:device:bootstrap:batch.
type Handler struct {
	deviceSync port.DeviceSyncClient
	dispatch   dispatcher.Dispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler.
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

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.SyncDeviceBootstrapBatch }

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

// handle runs the batch pipeline. The caller's deviceId comes from the
// AUTHENTICATED socket session (never the payload) — the service enforces
// caller == primaryDeviceId. Returns nil for every HANDLED outcome; non-nil
// only for genuinely unexpected infra failures.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive silent return.
		return nil
	}

	payload, ok := decode(args)
	if !ok {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	if err := payload.validate(); err != nil {
		fmt.Println("2222222222", err)
		slog.Warn("sync bootstrap:batch: invalid payload",
			"socket_id", socketID, "err", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}
	// Normalise nil → [] so an empty batch carries an empty array
	// (never "null").
	if payload.Conversations == nil {
		payload.Conversations = []conversation{}
	}
	// systemPayload is GROUP-only: on any other chat type it is not
	// processed — strip it so it never reaches the forwarded document.
	// On GROUP, an explicit null means "none" and is stripped too, so
	// the forwarded document never carries "systemPayload": null.
	for i := range payload.Conversations {
		group := payload.Conversations[i].chatTypeOrDefault() == chat.ChatTypeGroup
		for j := range payload.Conversations[i].Messages {
			m := &payload.Conversations[i].Messages[j]
			if !group || isJSONNull(m.SystemPayload) {
				m.SystemPayload = nil
			}
		}
	}
	conversationsJSON, clientStateJSON, err := marshalBatchParts(payload)
	if err != nil {
		fmt.Println("3333333333", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:batch: marshal batch: %w", err)
	}
	// batchIndex is validated non-nil, non-negative and within int32
	// above, so the deref and the conversion are safe.
	resp, err := h.deviceSync.AppendBatch(ctx, devicesync.AppendBatchRequest{
		SessionID:      payload.SessionID,
		TargetDeviceID: payload.TargetDeviceID,
		CallerDeviceID: session.DeviceID,
		BatchIndex:     int32(*payload.BatchIndex),
		Conversations:  conversationsJSON,
		ClientState:    clientStateJSON,
	})
	if err != nil {
		fmt.Println("44444444444", err)
		if isRejection(err) {
			slog.Warn("sync bootstrap:batch: batch rejected",
				"socket_id", socketID, "session_id", payload.SessionID, "err", err)
			syncdevicehandler.EmitCancelledToWebAndSocket(ctx, h.dispatch, socketID, session.UserID, payload.TargetDeviceID, payload.SessionID)
			return nil
		}
		// Infrastructure failure → INTERNAL_SERVER_ERROR via WithErrorRecovery.
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:batch: %w", err)
	}
	if resp.Outcome != devicesync.BatchOutcomeApplied && resp.Outcome != devicesync.BatchOutcomeDuplicate {
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:batch: unexpected outcome %q", resp.Outcome)
	}
	sess := resp.Session

	// Compute isLastBatch ONCE here so the web relay and the sender ack
	// carry an identical value for this batchIndex. Indexing is 1-based
	// (nextBatchIndex defaults to 1), so batches are numbered 1..totalBatches
	// and the LAST batch is batchIndex == totalBatches. The TotalBatches > 0
	// guard keeps isLast false when there are no batches (chatsCount == 0).
	isLast := sess.TotalBatches > 0 && *payload.BatchIndex == int(sess.TotalBatches)
	h.relayToWeb(ctx, sess, *payload.BatchIndex, isLast)
	// ALWAYS ack the SENDER (mobile) socket — for a duplicate too, re-emitting
	// the SAME ack (same payload, rebuilt from the unchanged session) so the
	// client can continue safely. sess.NextBatchIndex is the session cursor
	// (post-increment for a fresh non-last batch; unchanged for the last batch
	// and for a duplicate), so the duplicate's ack matches the original's.
	h.emitAck(ctx, socketID, payload.SessionID, payload.TargetDeviceID, *payload.BatchIndex, int(sess.NextBatchIndex), isLast)
	return nil
}

// relayToWeb emits sync:device:bootstrap:batch:ack to the targetDeviceId
// WEB device (sess.DeviceID is that device). Conversations are not
// included. isLast is computed once by the caller and shared with the
// sender ack. Best-effort: a relay failure is logged, not surfaced —
// the batch is already persisted.
func (h *Handler) relayToWeb(ctx context.Context, sess devicesync.Session, batchIndex int, isLast bool) {
	frame := response.Success(event.SyncDeviceBootstrapBatchAck, dataFrame{
		SessionID:   sess.SessionID,
		BatchIndex:  batchIndex,
		IsLastBatch: isLast,
	})
	if err := h.dispatch.RouteToDevice(ctx, sess.UserID, sess.DeviceID, frame); err != nil {
		slog.Warn("sync bootstrap:batch: relay to web failed (best-effort)",
			"session_id", sess.SessionID, "batch_index", batchIndex,
			"target_device_id", sess.DeviceID, "err", err)
	}
}

// emitAck sends sync:device:bootstrap:batch:ack to the SENDER (mobile)
// socket identified by socketID. Best-effort: the batch is already
// committed, so a failed ack is logged, not surfaced — the sender re-sends
// the batch (an idempotent no-op that re-emits the same ack).
func (h *Handler) emitAck(ctx context.Context, socketID, sessionID, targetDeviceID string, batchIndex, nextBatchIndex int, isLast bool) {
	frame := response.Success(event.SyncDeviceBootstrapBatchAck, batchAckData{
		SessionID:      sessionID,
		NextBatchIndex: nextBatchIndex,
		TargetDeviceID: targetDeviceID,
		BatchIndex:     batchIndex,
		IsLastBatch:    isLast,
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:batch: ack emit failed (best-effort)",
			"socket_id", socketID, "session_id", sessionID, "batch_index", batchIndex, "err", err)
	}
}

// emitError sends a structured sync:error frame ({event, status, data:{code}})
// and logs + swallows any emit failure.
func (h *Handler) emitError(ctx context.Context, socketID, code string) {
	frame := response.Error(event.SyncError, syncErrorData{Code: code})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:batch: error emit failed",
			"socket_id", socketID, "code", code, "err", err)
	}
}

// marshalBatchParts encodes the two JSON documents sent to the service:
// the conversations array and, only when present, the clientState object.
func marshalBatchParts(p batchPayload) (conversations, clientState []byte, err error) {
	conversations, err = json.Marshal(p.Conversations)
	if err != nil {
		return nil, nil, err
	}
	if p.ClientState == nil {
		return conversations, nil, nil
	}
	clientState, err = json.Marshal(p.ClientState)
	if err != nil {
		return nil, nil, err
	}
	return conversations, clientState, nil
}

// isRejection reports whether err is a service-side refusal of the batch
// (as opposed to an infrastructure failure).
func isRejection(err error) bool {
	var validationErr *devicesync.ValidationError
	if errors.As(err, &validationErr) {
		return true
	}
	for _, sentinel := range rejectionSentinels {
		if errors.Is(err, sentinel) {
			return true
		}
	}
	return false
}

var rejectionSentinels = []error{
	devicesync.ErrSessionNotFound,
	devicesync.ErrSessionMismatch,
	devicesync.ErrNotPrimaryDevice,
	devicesync.ErrSessionNotInProgress,
	devicesync.ErrBatchOutOfOrder,
	devicesync.ErrBatchSizeExceeded,
	devicesync.ErrPayloadTooLarge,
}

// decode pulls args[0] and unmarshals it into the payload. Empty args is a
// decode failure. Supports the JSON object, string, and []byte argument
// shapes the socket library may deliver — same flexible decode as the other
// inbound handlers.
func decode(args []any) (batchPayload, bool) {
	var p batchPayload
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
