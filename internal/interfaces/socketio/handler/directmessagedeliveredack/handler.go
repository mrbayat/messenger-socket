// Package directmessagedeliveredack contains the Socket.IO event
// handler for DIRECT_MESSAGE_DELIVERED_ACK. The handler is the
// receiver-side acknowledgement endpoint: a receiver's device emits
// this event carrying a BATCH of messageIds it has just received, and
// the gateway:
//
//  1. Decodes + validates the batch → BAD_REQUEST on failure (no
//     detail leaks; the validator's error is observability-only).
//
//  2. Emits a local-ACK echo back to the originating socket, carrying
//     the FULL request list. Done UNCONDITIONALLY (even when every id
//     is a duplicate) so the client always gets a structural
//     round-trip confirmation of the whole batch.
//
//  3. Atomically computes a first-delivered MASK over the whole batch
//     in ONE Redis round-trip via MessageAckTracker.MarkFirstBatch
//     (HSETNX per messageId field on the per-(chat,user) hash). The
//     atomicity is the idempotency guarantee — concurrent acks from a
//     user's multiple devices cannot both win "first" for a message.
//
//  4. ONLY for the first-delivered subset (mask == true): fan ONE
//     DIRECT_MESSAGE_DELIVERED_CONFIRM (carrying the list of
//     first-delivered ids) out to the original sender's devices.
//     Empty subset → nothing to broadcast.
//
// Error-mode asymmetry:
//
//   - Redis MarkFirstBatch failure → return non-nil error → wrapper
//     surfaces INTERNAL_SERVER_ERROR. The receiver's client retries;
//     on retry Redis is hopefully back and the markers get set
//     cleanly. (The echo already fired.)
//
//   - Broadcast failure → best-effort, log and continue. If the
//     sender isn't connected the broadcast naturally goes nowhere.
//
//   - Decode / validation failure → categorical BAD_REQUEST (data:
//     {}), return nil.
//
// PERSISTENCE: there is none on this path. The Redis first-delivered
// markers via MessageAckTracker handle idempotency for repeated acks;
// no durable record of ack events is kept.
package directmessagedeliveredack

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/metrickit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for
// DIRECT_MESSAGE_DELIVERED_ACK. Stateless beyond its injected
// dependencies:
//
//   - validator — structural validation of the inbound DTO.
//   - emit      — single-socket emit (local-ACK echo) AND multi-
//     room emit (DELIVERED_CONFIRM broadcast to the
//     sender's personal room). Same port; different
//     methods.
//   - tracker   — atomic first-delivery idempotency primitive
//     (Redis SET NX EX behind port.Cache).
//   - errors    — centralised SocketErrorResponder for the
//     BAD_REQUEST path (and indirectly, via the
//     WithErrorRecovery wrapper, for INTERNAL_SERVER_ERROR
//     on panics / unexpected non-nil returns).
type Handler struct {
	validator     directmessage.DirectMessageDeliveredAckValidator
	dispatch      dispatcher.Dispatcher
	tracker       directmessage.MessageAckTracker
	confirmFanout directmessage.DirectMessageDeliveredConfirmDispatcher
	errors        domainsocketio.SocketErrorResponder
	sessions      socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
//
// confirmFanout is the substrate-backed fanout for the first-delivery
// confirmation to the SENDER's devices. Replaces the legacy direct
// room.UserPersonal(senderID) emit — per-device delivery via
// EventDispatcher (allocate device_seq → Kafka persist → UserDevice
// room emit), wire payload preserved exactly except for the added
// deviceEventSeq field.
func NewHandler(
	validator directmessage.DirectMessageDeliveredAckValidator,
	dispatch dispatcher.Dispatcher,
	tracker directmessage.MessageAckTracker,
	confirmFanout directmessage.DirectMessageDeliveredConfirmDispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:     validator,
		dispatch:      dispatch,
		tracker:       tracker,
		confirmFanout: confirmFanout,
		errors:        errors,
		sessions:      sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageDeliveredAck }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// any panic or unexpected non-nil return translates into an
// INTERNAL_SERVER_ERROR emit to the originating socket. No
// `defer recover()` inside handle() itself; centralisation lives
// in the wrapper.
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
// outcome (success, validation rejection, duplicate ack); reserves
// non-nil for genuinely unexpected failures the wrapper should
// translate into INTERNAL_SERVER_ERROR. Specifically:
//
//   - Redis MarkFirst failure: non-nil. Client retries.
//   - Broadcast emit failure: nil. Log + continue; the Redis marker
//     is set so a retry would skip side effects entirely.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, decodeOK := decode(args)
	if !decodeOK {
		// TODO(observability): log decode failure server-side.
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

	// Receiver identity from the per-socket session store
	// (populated by IDENTIFY, validated per-event by the auth
	// middleware). The receiver who's acking is the OWNER of this
	// socket. The defensive !ok branch covers the disconnect-
	// cleanup race (auth middleware already gated; treat as
	// silent no-op).
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	receiverUserID := session.UserID
	receiverDeviceID := session.DeviceID
	// Step 1: Local ACK echo to the originating socket. Fires
	// UNCONDITIONALLY — even when every id is a duplicate. The
	// client's retry logic shouldn't have to distinguish "you're
	// being silently dropped" from "the server already saw this":
	// every ack gets a server response. The echo carries the FULL
	// request list (not just the first-delivered subset) — it
	// confirms receipt of the whole batch. Emit failures here are
	// best-effort (the client's own ack-retry flow covers it).
	echo := directmessage.DirectMessageDeliveredAckEcho{
		ChatID:     payload.ChatID,
		MessageIDs: payload.MessageIDs,
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, response.Success(event.DirectMessageDeliveredAck, echo)); err != nil {
		// Continue — the idempotency check still needs to run so
		// duplicate-ack accounting stays correct.
		slog.Warn("direct-message-delivered-ack: echo emit failed",
			"socket_id", socketID,
			"message_count", len(payload.MessageIDs),
			"err", err,
		)
	}

	// Step 2: Atomic first-delivery mask over the WHOLE batch in a
	// single Redis round-trip. mask[i] reports whether messageIDs[i]
	// is the first (DELIVERED, chat, message, user) claim. Concurrent
	// acks from the user's multiple devices race here per-field and
	// exactly one wins "first" per message. The atomicity is the
	// entire correctness story — there is intentionally NO separate
	// IsFirst + Mark pair.
	mask, err := h.tracker.MarkFirstBatch(
		ctx,
		directmessage.AckTypeDelivered,
		payload.ChatID,
		receiverUserID,
		payload.MessageIDs,
	)
	if err != nil {
		// Transient Redis failure. Return non-nil so the wrapper
		// emits INTERNAL_SERVER_ERROR; the client's ack retry will
		// race through this path again, and Redis-up resolves
		// cleanly. The echo already fired above; returning nil would
		// silently lose the side effects for this batch.
		return fmt.Errorf("direct-message-delivered-ack: mark-first-batch: %w", err)
	}

	// Step 3: collect the first-delivered subset. mask is
	// index-aligned with payload.MessageIDs (we never reordered it),
	// so firstIDs preserves the original order. An intra-batch
	// duplicate id is marked first only on its first occurrence.
	firstIDs := collectFirstDelivered(payload.MessageIDs, mask)
	if len(firstIDs) == 0 {
		// All ids were duplicates (other device / retry). The local
		// echo already fired; nothing to broadcast.
		// TODO(observability): increment a "ack_duplicate_batch" counter.
		return nil
	}

	for range firstIDs {
		metrickit.MessageDelivered(ctx, "direct_message", "direct")
	}

	// Step 4: First-delivery side effect — fan ONE DELIVERED_CONFIRM
	// (carrying all firstIDs) out to the original sender's devices via
	// the device-event substrate. The MarkFirstBatch above is the
	// idempotency gate; if the fanout below silently no-ops (sender
	// offline / device resolution failure / per-device dispatch
	// failure), the markers remain set and a client retry would skip
	// this step — the right outcome: we don't want duplicate confirms
	// from a retry, we accept that this single attempt is the one shot.
	//
	// Per-device dispatch via the substrate (device_seq allocated ONCE
	// per device for the batched event, Kafka-persisted, then per-device
	// emit). Wire data carries {chatId, messageIds, userId, deviceId,
	// status} + deviceEventSeq; the broadcast event name
	// (DIRECT_MESSAGE_DELIVERED_CONFIRM) is unchanged.
	//
	// Best-effort: confirmFanout.Dispatch returns nil for every handled
	// outcome (fire-and-forget by contract). We swallow the returned
	// nil-or-error defensively + continue.
	dispatchErr := h.confirmFanout.Dispatch(ctx, directmessage.DeliveredConfirmDispatchInput{
		SenderID:         payload.SenderID,
		ReceiverUserID:   receiverUserID,
		ReceiverDeviceID: receiverDeviceID,
		ChatID:           payload.ChatID,
		MessageIDs:       firstIDs,
		Status:           directmessage.AckTypeDelivered,
	})
	if dispatchErr != nil {
		// Defensive: the dispatcher contract says nil-only. If a
		// future implementation diverges, log + continue rather than
		// breaking the ACK handler flow.
		slog.Error("direct-message-delivered-ack: confirm fanout returned error (best-effort; ack flow continues)",
			"category", "DISPATCH",
			"subCategory", "DELIVERED_CONFIRM",
			"sender_id", payload.SenderID,
			"message_count", len(firstIDs),
			"err", dispatchErr,
		)
	}

	return nil
}

// collectFirstDelivered returns the subset of ids whose index-aligned
// mask entry is true, preserving original order. mask MUST be aligned
// with ids (same length, positional) — the handler passes the exact
// slice it gave MarkFirstBatch, so alignment holds. A length mismatch
// is treated defensively as "nothing first" rather than risking an
// out-of-range read; the tracker already guards the length invariant.
func collectFirstDelivered(ids []string, mask []bool) []string {
	if len(mask) != len(ids) {
		return nil
	}
	firstIDs := make([]string, 0, len(ids))
	for i, isFirst := range mask {
		if isFirst {
			firstIDs = append(firstIDs, ids[i])
		}
	}
	return firstIDs
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the batch DTO. Supports JSON objects or
// JSON.stringify (string / []byte). Returns false on any decode
// failure so the caller surfaces a single BAD_REQUEST rather than
// partial state.
//
// ROLLOUT COMPAT: a pre-batch client sending a single `messageId` (and
// no `messageIds`) is folded into a one-element MessageIDs so both
// wire shapes work during the migration. New clients send `messageIds`
// and the legacy field is ignored. Validation of the folded result
// happens downstream in the validator.
func decode(args []any) (directmessage.DirectChatDeliveredAckPayload, bool) {
	var p directmessage.DirectChatDeliveredAckPayload
	if len(args) == 0 {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
	case []byte:
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
	}
	foldLegacyMessageID(&p)
	return p, true
}

// foldLegacyMessageID maps a legacy single `messageId` into MessageIDs
// when the client did not send the batch field. No-op for batch
// clients (MessageIDs already populated) and for the empty case (the
// validator rejects an empty MessageIDs).
func foldLegacyMessageID(p *directmessage.DirectChatDeliveredAckPayload) {
	if len(p.MessageIDs) == 0 && p.MessageID != "" {
		p.MessageIDs = []string{p.MessageID}
	}
	p.MessageID = ""
}
