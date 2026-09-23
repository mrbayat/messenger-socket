// Package editdirectmessage contains the Socket.IO event handler
// for EDIT_DIRECT_MESSAGE. The orchestration MIRRORS
// DIRECT_MESSAGE_SEND precisely — same flow order, same block-check
// semantics, same dual-fanout pattern:
//
//  1. Decode → BAD_REQUEST on failure.
//
//  2. Validate → BAD_REQUEST on failure (validator's err is
//     observability-only; never reaches the wire).
//
//  3. Session capture (auth middleware guarantees an entry; the
//     defensive !ok branch returns silently because the middleware
//     already emitted ACCESS_DENIED).
//
//  4. Block check (UserBlockService.IsBlocked, fail-OPEN on error).
//
//     5a. BLOCKED branch (receiver has blocked sender):
//     - Run sender-companion sync (sender's OTHER devices still
//     need to see "you edited this").
//     - Emit ack to the originating socket (block is invisible
//     to sender per messenger UX convention — silent-drop would
//     cause the sender's client to time out).
//     - SKIP receiver fanout. No receiver device learns of the
//     edit.
//
//     5b. NON-BLOCKED branch:
//     - Emit ack to the originating socket.
//     - Fire post-ack fanout (receiver delivery + sender-companion
//     sync) — best-effort, doesn't gate the ack.
//
// Both ack and validation-error emits target the originating socket
// via EmitToSocket — NOT the user's personal room (which would
// deliver to every device the sender has connected).
//
// PERSISTENCE: there is none on this path. The gateway-side
// edit flow is realtime-fanout-only — no server-side durable record
// of edits exists via this code path. Consistent with the broader
// outbox-removal architecture.
//
// AUTHORIZATION beyond block-check: there is none. The handler
// trusts the client-supplied messageId — there's no server-side
// message-ownership store in scope (the persistence layer was
// removed). If product later requires "you can only edit messages
// you sent" enforcement, that's a separate scoped change.
//
// Handler-recovery contract: handle() returns nil for ALL handled
// outcomes (success, validation rejection, block rejection).
// Non-nil is reserved for genuinely unexpected failures the
// WithErrorRecovery wrapper translates into INTERNAL_SERVER_ERROR.
package editdirectmessage

import (
	"log/slog"

	"context"
	"encoding/json"
	"fmt"
	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/routing/dispatcher"
	userblocksvc "socket-gateway-service/internal/application/service/userblock"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for EDIT_DIRECT_MESSAGE.
// Stateless beyond its injected dependencies — structural twin of
// directmessagesend.Handler with:
//
//   - No response builder (no new UUIDv7 generation — edits
//     reference an existing messageId supplied by the client).
//   - Different dispatcher types (EditDirectMessageDeliveryDispatcher,
//     EditDirectMessageSenderSyncDispatcher).
//
// Everything else (validator, emit, userBlocks, errors, sessions)
// is structurally identical to the send handler.
type Handler struct {
	validator  directmessage.EditDirectMessageValidator
	dispatch   dispatcher.Dispatcher
	userBlocks userblocksvc.UserBlockService
	dispatcher directmessage.EditDirectMessageDeliveryDispatcher
	senderSync directmessage.EditDirectMessageSenderSyncDispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
func NewHandler(
	validator directmessage.EditDirectMessageValidator,
	dispatch dispatcher.Dispatcher,
	userBlocks userblocksvc.UserBlockService,
	dispatcher directmessage.EditDirectMessageDeliveryDispatcher,
	senderSync directmessage.EditDirectMessageSenderSyncDispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		dispatch:   dispatch,
		userBlocks: userBlocks,
		dispatcher: dispatcher,
		senderSync: senderSync,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.EditDirectMessage }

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

// handle is the inner handler body. Returns nil for every HANDLED
// outcome.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}
	if err := h.validator.Validate(payload); err != nil {
		slog.WarnContext(ctx, "bad request: validation failed",
			slog.String("event", h.Event()),
			slog.String("socket_id", socketID),
			slog.Any("error", err),
			logkit.Component("socketio"),
		)
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry; defensive !ok branch returns silently
	// (the middleware already emitted ACCESS_DENIED; we don't
	// double-emit).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderUserID := session.UserID
	senderDeviceID := session.DeviceID

	// Build the ACK envelope ONCE so both branches emit the same
	// shape (mirrors send's "build before block-check" choice —
	// keeps the envelope deterministic regardless of the block
	// outcome).
	ackEnvelope := directmessage.EditDirectMessageResponseEnvelope{
		Event:  event.EditDirectMessageResponse,
		Status: directmessage.StatusSuccess,
		Data: directmessage.EditDirectMessageResponseData{
			ChatID:    payload.ChatID,
			MessageID: payload.MessageID,
		},
	}

	// Block-validation guard.
	//
	// Direction (read carefully): we are asking "has the RECEIVER
	// (payload.ReceiverUserID, the blocker) added the SENDER
	// (senderUserID, the blocked) to their block list?".
	// UserBlockService.IsBlocked's parameter order is
	// (blockerID, blockedID); the call below honours that.
	//
	// On block-service error: fail-OPEN — treat as not blocked.
	// Block enforcement is a privacy feature, not a security gate;
	// an occasional leak during a real outage is preferable to
	// every legitimate edit during the same outage appearing
	// broken to the user.
	// TODO(observability): log + metric the block-service failure
	// so a chronic outage is detectable.
	blocked, blockErr := h.userBlocks.IsBlocked(ctx, payload.ReceiverUserID, senderUserID)
	if blockErr != nil {
		blocked = false
	}

	if blocked {
		// BLOCKED branch.
		//
		// Receiver-side fanout is skipped — the receiver must not
		// see the edit (privacy guarantee). The sender's other
		// devices STILL receive the sync (they're the sender's own
		// devices; the receiver's block does not apply to them).
		//
		// The ack STILL emits — same wire shape as a successful
		// non-blocked edit. Suppressing the ack would leak the
		// block to the sender via timing.
		//
		// TODO(observability): increment a "blocked_edit_silenced"
		// counter so chronic abusive-sender patterns are visible
		// to operations (NEVER to the sender).
		_ = h.senderSync.Dispatch(ctx, h.buildSenderSyncInput(payload, senderUserID, senderDeviceID))
		_ = h.dispatch.EmitLocal(ctx, socketID, ackEnvelope)
		return nil
	}

	// NON-BLOCKED branch.
	//
	// Emit the sender ack, then run the post-ack best-effort
	// fanout. Order mirrors the send handler — the originating
	// socket gets immediate confirmation; the fanout latency is
	// invisible to the sender.
	if err := h.dispatch.EmitLocal(ctx, socketID, ackEnvelope); err != nil {
		return fmt.Errorf("edit-direct-message: emit ack: %w", err)
	}

	// Post-ack fanout — best-effort, doesn't gate the sender's
	// perceived completion. Sequential dispatch (same rationale as
	// the send handler's dispatchAsyncFanout: per-dispatcher
	// failures are isolated; target rooms are disjoint so the
	// Socket.IO adapter parallelizes per-room natively; goroutine
	// + WaitGroup overhead would dwarf the marginal gain).
	h.dispatchAsyncFanout(ctx, payload, senderUserID, senderDeviceID)
	return nil
}

// dispatchAsyncFanout runs the post-ack best-effort work: receiver
// delivery + sender-companion sync. Sequential — see send handler's
// equivalent for the concurrency-rationale doc.
func (h *Handler) dispatchAsyncFanout(
	ctx context.Context,
	payload directmessage.EditDirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) {
	_ = h.dispatcher.Dispatch(ctx, h.buildDeliveryInput(payload, senderUserID, senderDeviceID))
	_ = h.senderSync.Dispatch(ctx, h.buildSenderSyncInput(payload, senderUserID, senderDeviceID))
}

// buildDeliveryInput assembles the receiver-side fanout input from
// the validated payload + session-derived sender identity.
// senderDeviceID comes from the authenticated session — never from
// the inbound payload.
func (h *Handler) buildDeliveryInput(
	payload directmessage.EditDirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.EditDeliveryDispatchInput {
	return directmessage.EditDeliveryDispatchInput{
		MessageID:      payload.MessageID,
		ChatID:         payload.ChatID,
		ReceiverUserID: payload.ReceiverUserID,
		SenderUserID:   senderUserID,
		SenderDeviceID: senderDeviceID,
		Envelopes:      payload.Envelopes,
	}
}

// buildSenderSyncInput assembles the sender-companion fanout input.
// Used in BOTH the blocked branch (sender's other devices still
// receive the edit-sync) and the non-blocked post-ack fanout —
// extracted to avoid duplicating the field literal across two call
// sites that would otherwise drift independently.
//
// OriginatingDeviceID is the authenticated session's DeviceID; the
// companion dispatcher uses it to exclude the device that issued
// the edit from the fanout (it already has the edit locally).
func (h *Handler) buildSenderSyncInput(
	payload directmessage.EditDirectChatMessagePayload,
	senderUserID, senderDeviceID string,
) directmessage.EditSenderDeviceSyncInput {
	return directmessage.EditSenderDeviceSyncInput{
		MessageID:           payload.MessageID,
		ChatID:              payload.ChatID,
		ReceiverUserID:      payload.ReceiverUserID,
		SenderUserID:        senderUserID,
		OriginatingDeviceID: senderDeviceID,
		Envelopes:           payload.Envelopes,
	}
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Same shape as the send handler's
// decode — kept per-handler rather than extracted because the target
// type differs.
func decode(args []any) (directmessage.EditDirectChatMessagePayload, bool) {
	var p directmessage.EditDirectChatMessagePayload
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
