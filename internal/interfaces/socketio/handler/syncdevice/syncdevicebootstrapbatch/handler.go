// Package syncdevicebootstrapbatch is the Socket.IO event handler for
// sync:device:bootstrap:batch — the PRIMARY (mobile) device streaming one
// ordered batch of conversations during a bootstrap transfer (Phase 2).
//
// Pipeline (Mobile → Server → Web): validate the payload + the session
// state, delegate to BootstrapService.AppendBatch (which persists the batch
// to Redis FIRST, then atomically advances nextBatchIndex/lastDeliveredBatch),
// and relay a batch:ack (without conversations) to the targetDeviceId WEB
// device via sync:device:bootstrap:batch:ack. ALL session-state + Redis logic lives in the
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
	syncdevicebootstrapbatchvalidatorsvc "socket-gateway-service/internal/application/service/syncdevicebootstrapbatchvalidator"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	syncdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice"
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

// conversation / batchMessage mirror the nested inbound payload shape.
//
// ReceiverDisplayName is optional: missing / empty is accepted by
// validPayload, omitempty keeps it off the wire when unset, and because
// conversations are persisted as an opaque JSON blob
// (json.Marshal → BootstrapBatch Redis key) the field is stored alongside
// the other conversation fields whenever the client sends it.
//
// ReceiverUnreadMessage is required (pointer so a missing field is
// distinguishable from 0). 0 is a valid unread count; negatives are
// rejected. It is persisted on the same BootstrapBatch Redis blob.
type conversation struct {
	ConversationID        string         `json:"conversationId"`
	ReceiverUserID        string         `json:"receiverUserId"`
	ReceiverDisplayName   string         `json:"receiverDisplayName,omitempty"`
	ReceiverUnreadMessage *int           `json:"receiverUnreadMessage"`
	Messages              []batchMessage `json:"messages"`
}

// batchMessage is one E2E-ciphertext message. Pointer fields encode
// presence on the wire: IsForward / IsOutgoing / Timestamp are
// *required* (a missing field decodes to nil and is rejected by
// validPayload), while ReplyToMessageID is *optional* — `omitempty`
// keeps it off the wire unless the message is a reply, so it
// round-trips to the web client unchanged. MessageStatus is optional
// too (SENT / DELIVERED / READ when present; omitempty keeps it off the
// persisted blob when unset).
type batchMessage struct {
	MessageID        string  `json:"messageId"`
	MessageType      string  `json:"messageType"`
	MessageStatus    string  `json:"messageStatus,omitempty"`
	ReplyToMessageID *string `json:"replyToMessageId,omitempty"`
	IsForward        *bool   `json:"isForward"`
	IsOutgoing       *bool   `json:"isOutgoing"`
	Ciphertext       string  `json:"ciphertext"`
	Timestamp        *int64  `json:"timestamp"`
}

// dataFrame is the data block of the sync:device:bootstrap:batch:ack
// frame relayed to the web client (rides inside the standard
// {event, status, data} envelope). Conversations stay server-side
// (persisted on the batch key); they are not forwarded to web.
type dataFrame struct {
	SessionID   string `json:"sessionId"`
	BatchIndex  int    `json:"batchIndex"`
	IsLastBatch bool   `json:"isLastBatch"`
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
	validator *syncdevicebootstrapbatchvalidatorsvc.Service
}

// NewHandler wires the handler.
func NewHandler(
	bootstrap devicebootstrapsvc.BootstrapService,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		bootstrap: bootstrap,
		dispatch:  dispatch,
		errors:    errors,
		sessions:  sessions,
		validator: syncdevicebootstrapbatchvalidatorsvc.NewService(),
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
	if err := h.validator.Validate(toValidatorPayload(payload)); err != nil {
		slog.Warn("sync bootstrap:batch: invalid payload",
			"socket_id", socketID, "err", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}
	// Normalise nil → [] so the persisted blob carries an empty array
	// (never "null") for an empty batch.
	if payload.Conversations == nil {
		payload.Conversations = []conversation{}
	}
	// Serialize the conversations once for persistence (opaque blob).
	convBlob, err := json.Marshal(payload.Conversations)
	if err != nil {
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:batch: marshal conversations: %w", err)
	}
	sess, outcome, err := h.bootstrap.AppendBatch(
		ctx, payload.SessionID, payload.TargetDeviceID, session.DeviceID,
		*payload.BatchIndex, len(payload.Conversations), convBlob)
	if err != nil {
		// Infrastructure failure → INTERNAL_SERVER_ERROR via WithErrorRecovery.
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return fmt.Errorf("sync bootstrap:batch: %w", err)
	}
	if outcome == devicebootstrapsvc.BatchRejected {
		syncdevicehandler.EmitCancelledToWebAndSocket(ctx, h.dispatch, socketID, session.UserID, payload.TargetDeviceID, payload.SessionID)
		return nil
	}

	// Compute isLastBatch ONCE here so the web relay and the sender ack
	// carry an identical value for this batchIndex. Indexing is 1-based
	// (nextBatchIndex defaults to 1), so batches are numbered 1..totalBatches
	// and the LAST batch is batchIndex == totalBatches. The TotalBatches > 0
	// guard keeps isLast false when there are no batches (chatsCount == 0).
	isLast := sess.TotalBatches > 0 && *payload.BatchIndex == sess.TotalBatches
	h.relayToWeb(ctx, sess, *payload.BatchIndex, isLast)
	// ALWAYS ack the SENDER (mobile) socket — for a duplicate too, re-emitting
	// the SAME ack (same payload, rebuilt from the unchanged session) so the
	// client can continue safely. sess.NextBatchIndex is the session cursor
	// (post-increment for a fresh non-last batch; unchanged for the last batch
	// and for a duplicate), so the duplicate's ack matches the original's.
	h.emitAck(ctx, socketID, payload.SessionID, payload.TargetDeviceID, *payload.BatchIndex, sess.NextBatchIndex, isLast)
	return nil
}

// relayToWeb emits sync:device:bootstrap:batch:ack to the targetDeviceId
// WEB device (sess.DeviceID is that device). Conversations are not
// included. isLast is computed once by the caller and shared with the
// sender ack. Best-effort: a relay failure is logged, not surfaced —
// the batch is already persisted.
func (h *Handler) relayToWeb(ctx context.Context, sess devicebootstrapsvc.Session, batchIndex int, isLast bool) {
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

// toValidatorPayload maps the wire DTO into the validator input shape.
func toValidatorPayload(p batchPayload) syncdevicebootstrapbatchvalidatorsvc.Payload {
	conversations := make([]syncdevicebootstrapbatchvalidatorsvc.Conversation, 0, len(p.Conversations))
	for _, c := range p.Conversations {
		messages := make([]syncdevicebootstrapbatchvalidatorsvc.Message, 0, len(c.Messages))
		for _, m := range c.Messages {
			messages = append(messages, syncdevicebootstrapbatchvalidatorsvc.Message{
				MessageID:        m.MessageID,
				MessageType:      m.MessageType,
				MessageStatus:    m.MessageStatus,
				ReplyToMessageID: m.ReplyToMessageID,
				IsForward:        m.IsForward,
				IsOutgoing:       m.IsOutgoing,
				Ciphertext:       m.Ciphertext,
				Timestamp:        m.Timestamp,
			})
		}
		conversations = append(conversations, syncdevicebootstrapbatchvalidatorsvc.Conversation{
			ConversationID:        c.ConversationID,
			ReceiverUserID:        c.ReceiverUserID,
			ReceiverDisplayName:   c.ReceiverDisplayName,
			ReceiverUnreadMessage: c.ReceiverUnreadMessage,
			Messages:              messages,
		})
	}
	return syncdevicebootstrapbatchvalidatorsvc.Payload{
		SessionID:      p.SessionID,
		TargetDeviceID: p.TargetDeviceID,
		BatchIndex:     p.BatchIndex,
		Conversations:  conversations,
	}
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
