// Package syncdevicebootstrapbatch is the Socket.IO event handler for
// sync:device:bootstrap:batch — the PRIMARY (mobile) device streaming one
// ordered batch of conversations during a bootstrap transfer (Phase 2).
//
// Pipeline (Mobile → Server → Web): validate the payload + the session
// state, delegate to BootstrapService.AppendBatch (which persists the batch
// to Redis FIRST, then atomically advances nextBatchIndex/lastDeliveredBatch),
// and relay the batch to the targetDeviceId WEB device via
// sync:device:bootstrap:data. ALL session-state + Redis logic lives in the
// service; this handler is transport-only.
//
// The session is resolved directly by targetDeviceId (the web device — the
// session's Redis key); the caller's deviceId comes from the AUTHENTICATED
// socket session (the mobile) and the service enforces caller ==
// primaryDeviceId.
//
// Error policy (mirrors the sibling request/accepted handlers):
//   - Client-fault (missing/mismatched session, wrong status, non-primary
//     caller, out-of-order index, too many conversations, bad shape) → emit a
//     structured sync:error frame and return nil (handled).
//   - Server-fault (Redis outage, exhausted CAS retries) → return the error
//     so WithErrorRecovery emits the cross-cutting INTERNAL_SERVER_ERROR.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapbatch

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
// path (bad shape AND failed session-state validation). The client's job is
// to correct/abort the batch; the server never leaks WHY beyond the code.
const codeInvalidPayload = "INVALID_PAYLOAD syncdevicebootstrapbatch"

// batchPayload is the inbound wire shape.
//
// BatchIndex is a *int so a MISSING field (nil) is distinguishable from a
// legitimate 0 — the spec requires it present and non-negative.
type batchPayload struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	BatchIndex     *int           `json:"batchIndex"`
	Conversations  []conversation `json:"conversations"`
}

// conversation / batchMessage mirror the nested payload shape and are reused
// verbatim in the outbound sync:device:bootstrap:data relay.
//
// ReceiverDisplayName is optional: missing / empty is accepted by
// validPayload, omitempty keeps it off the wire when unset, and because
// conversations are persisted as an opaque JSON blob
// (json.Marshal → BootstrapBatch Redis key) the field is stored alongside
// the other conversation fields whenever the client sends it.
type conversation struct {
	ConversationID      string         `json:"conversationId"`
	ReceiverUserID      string         `json:"receiverUserId"`
	ReceiverDisplayName string         `json:"receiverDisplayName,omitempty"`
	Messages            []batchMessage `json:"messages"`
}

// batchMessage is one E2E-ciphertext message. Pointer fields encode
// presence on the wire: IsForward / IsOutgoing / Timestamp are
// *required* (a missing field decodes to nil and is rejected by
// validPayload), while ReplyToMessageID is *optional* — `omitempty`
// keeps it off the wire unless the message is a reply, so it
// round-trips to the web client unchanged.
type batchMessage struct {
	MessageID        string  `json:"messageId"`
	MessageType      string  `json:"messageType"`
	ReplyToMessageID *string `json:"replyToMessageId,omitempty"`
	IsForward        *bool   `json:"isForward"`
	IsOutgoing       *bool   `json:"isOutgoing"`
	Ciphertext       string  `json:"ciphertext"`
	Timestamp        *int64  `json:"timestamp"`
}

// dataFrame is the data block of the sync:device:bootstrap:data frame relayed
// to the web client (rides inside the standard {event, status, data} envelope).
type dataFrame struct {
	SessionID     string         `json:"sessionId"`
	BatchIndex    int            `json:"batchIndex"`
	IsLastBatch   bool           `json:"isLastBatch"`
	Conversations []conversation `json:"conversations"`
}

// batchAckData is the data block of the sync:device:bootstrap:batch:ack
// frame sent back to the sender (mobile) socket. nextBatchIndex is the
// session's post-increment cursor; batchIndex echoes the index just sent;
// isLastBatch is the SAME value relayed to web for this batchIndex.
type batchAckData struct {
	SessionID      string `json:"sessionId"`
	NextBatchIndex int    `json:"nextBatchIndex"`
	TargetDeviceID string `json:"targetDeviceId"`
	BatchIndex     int    `json:"batchIndex"`
	IsLastBatch    bool   `json:"isLastBatch"`
}

// syncErrorData is the data block of a sync:error frame.
type syncErrorData struct {
	Code string `json:"code"`
}

// Handler implements handler.Registrar for sync:device:bootstrap:batch.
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
	fmt.Println("syncdevicebootstrapbatch 111111")
	session, ok := h.sessions.Get(socketID)
	if !ok {
		// Auth middleware should have gated this; defensive silent return.
		return nil
	}

	payload, ok := decode(args)
	if !ok || !validPayload(payload) {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}
	// Normalise nil → [] so the persisted blob AND the relayed frame both
	// carry an empty array (never "null") for an empty batch.
	if payload.Conversations == nil {
		payload.Conversations = []conversation{}
	}
	// Serialize the conversations once for persistence (opaque blob to the
	// service); the typed slice is reused for the web relay.
	convBlob, err := json.Marshal(payload.Conversations)
	if err != nil {
		return fmt.Errorf("sync bootstrap:batch: marshal conversations: %w", err)
	}
	sess, outcome, err := h.bootstrap.AppendBatch(
		ctx, payload.SessionID, payload.TargetDeviceID, session.DeviceID,
		*payload.BatchIndex, len(payload.Conversations), convBlob)
	if err != nil {
		// Infrastructure failure → INTERNAL_SERVER_ERROR via WithErrorRecovery.
		return fmt.Errorf("sync bootstrap:batch: %w", err)
	}
	if outcome == devicebootstrapsvc.BatchRejected {
		h.emitError(ctx, socketID, codeInvalidPayload)
		return nil
	}

	// Compute isLastBatch ONCE here so the web relay and the sender ack
	// carry an identical value for this batchIndex. Indexing is 1-based
	// (nextBatchIndex defaults to 1), so batches are numbered 1..totalBatches
	// and the LAST batch is batchIndex == totalBatches. The TotalBatches > 0
	// guard keeps isLast false when there are no batches (chatsCount == 0).
	isLast := sess.TotalBatches > 0 && *payload.BatchIndex == sess.TotalBatches
	fmt.Println("syncdevicebootstrapbatch 22222")
	// Relay to web ONLY for a freshly-applied batch. A DUPLICATE was already
	// persisted + relayed on its first processing, so re-relaying would
	// double-send to web — skip it (the service also left state untouched).
	if outcome == devicebootstrapsvc.BatchApplied {
		fmt.Println("syncdevicebootstrapbatch 3333")
		h.relayToWeb(ctx, sess, *payload.BatchIndex, isLast, payload.Conversations)
	}
	fmt.Println("syncdevicebootstrapbatch 4444")
	// ALWAYS ack the SENDER (mobile) socket — for a duplicate too, re-emitting
	// the SAME ack (same payload, rebuilt from the unchanged session) so the
	// client can continue safely. sess.NextBatchIndex is the session cursor
	// (post-increment for a fresh non-last batch; unchanged for the last batch
	// and for a duplicate), so the duplicate's ack matches the original's.
	h.emitAck(ctx, socketID, payload.SessionID, payload.TargetDeviceID, *payload.BatchIndex, sess.NextBatchIndex, isLast)
	return nil
}

// relayToWeb emits sync:device:bootstrap:data to the targetDeviceId WEB
// device's UserDevice room (sess.DeviceID is that device). isLast is computed
// once by the caller and shared with the sender ack. Best-effort: a relay
// failure is logged, not surfaced — the batch is already persisted and a
// re-send re-relays.
func (h *Handler) relayToWeb(ctx context.Context, sess devicebootstrapsvc.Session, batchIndex int, isLast bool, conversations []conversation) {
	frame := response.Success(event.SyncDeviceBootstrapData, dataFrame{
		SessionID:     sess.SessionID,
		BatchIndex:    batchIndex,
		IsLastBatch:   isLast,
		Conversations: conversations,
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

// validPayload enforces the inbound shape: sessionId + targetDeviceId
// present, batchIndex present + non-negative, and every conversation/message
// well-formed. The session-state rules (status, primary caller,
// targetDeviceId == session.deviceId, ordered index, length bound) are
// enforced by the service against Redis.
func validPayload(p batchPayload) bool {
	if p.SessionID == "" || p.TargetDeviceID == "" || p.BatchIndex == nil || *p.BatchIndex < 0 {
		return false
	}
	for _, c := range p.Conversations {
		// receiverDisplayName is optional — only conversationId +
		// receiverUserId are required at the conversation level.
		if c.ConversationID == "" || c.ReceiverUserID == "" {
			return false
		}
		for _, m := range c.Messages {
			// replyToMessageId is optional/nullable — every other field is
			// required (IsForward / IsOutgoing / Timestamp via non-nil
			// pointer presence).
			if m.MessageID == "" || m.MessageType == "" || m.IsForward == nil ||
				m.IsOutgoing == nil || m.Ciphertext == "" || m.Timestamp == nil {

				return false
			}
		}
	}
	return true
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
