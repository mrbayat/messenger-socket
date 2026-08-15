// Package directmessageseenack contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEEN_ACK. The handler is the receiver-side
// read-receipt endpoint: a receiver's device emits this event
// carrying a BATCH of messageIds the user has actually viewed, and
// the gateway:
//
//  1. Decodes + validates the batch → BAD_REQUEST on failure (no
//     detail leaks).
//  2. Emits a local-ACK echo back to the originating socket carrying
//     the FULL request list, UNCONDITIONALLY (even when every id is a
//     duplicate).
//  3. Atomically computes a first-seen MASK over the whole batch in
//     ONE Redis round-trip via the SHARED MessageAckTracker
//     (MarkFirstBatch — HSETNX per messageId field on the
//     per-(chat,user) hash). The AckType parameter namespaces the
//     Redis key so DELIVERED and SEEN markers coexist for the same
//     message without colliding.
//  4. ONLY for the first-seen subset (mask == true): fan ONE
//     DIRECT_MESSAGE_SEEN (NOT _CONFIRM — the cross-platform spec
//     uses the unsuffixed name; do not "fix" the asymmetry with
//     DELIVERED_CONFIRM) carrying the list of first-seen ids out to
//     the original sender's devices. Minimal payload — chatId +
//     messageIds only. Empty subset → nothing to broadcast.
//
// Error-mode asymmetry (identical to DELIVERED handler — see its
// package doc):
//
//   - Redis MarkFirstBatch failure → return non-nil → wrapper emits
//     INTERNAL_SERVER_ERROR; client retries. (The echo already fired.)
//   - Broadcast failure → log + continue (best-effort).
//   - Decode / validation failure → categorical BAD_REQUEST (data:
//     {}), return nil.
//
// PERSISTENCE: there is none on this path. The Redis first-seen
// markers via MessageAckTracker handle idempotency for repeated acks;
// no durable record of ack events is kept.
//
// REUSE STATEMENT: this handler shares MessageAckTracker (and thus the
// per-(chat,user) ack hash) with the DELIVERED handler — single and
// batch acks for the same message dedup against each other through the
// same MarkFirstBatch. The two handlers are intentional twins;
// extracting a base type would over-abstract for only two ack types.
package directmessageseenack

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"github.com/matfagroup/otelkit/metrickit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEEN_ACK.
// Dependency list intentionally identical to
// DirectMessageDeliveredAckHandler — the shared MessageAckTracker /
// SocketErrorResponder are wired ONCE in DI and injected into both
// handlers.
type Handler struct {
	validator  directmessage.DirectMessageSeenAckValidator
	dispatch   dispatcher.Dispatcher
	tracker    directmessage.MessageAckTracker
	seenFanout directmessage.DirectMessageSeenDispatcher
	errors     domainsocketio.SocketErrorResponder
	sessions   socketsession.SocketSessionStore
}

// NewHandler wires the handler from its dependencies.
//
// seenFanout is the substrate-backed fanout for the first-seen
// broadcast to the SENDER's devices. Replaces the legacy direct
// room.UserPersonal(senderID) emit — per-device delivery via
// EventDispatcher (allocate device_seq → Kafka persist → UserDevice
// room emit), wire payload preserved exactly except for the added
// deviceEventSeq field.
func NewHandler(
	validator directmessage.DirectMessageSeenAckValidator,
	dispatch dispatcher.Dispatcher,
	tracker directmessage.MessageAckTracker,
	seenFanout directmessage.DirectMessageSeenDispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
) *Handler {
	return &Handler{
		validator:  validator,
		dispatch:   dispatch,
		tracker:    tracker,
		seenFanout: seenFanout,
		errors:     errors,
		sessions:   sessions,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageSeenAck }

// Bind installs the listener on s, wrapped by WithErrorRecovery so
// panics / unexpected non-nil returns surface as INTERNAL_SERVER_ERROR
// to the originating socket.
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
// non-nil for Redis MarkFirst failure (the only path that triggers
// INTERNAL_SERVER_ERROR — broadcast failures are log-and-continue).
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
	// middleware). Defensive !ok branch covers the
	// disconnect-cleanup race; treat as silent no-op.
	session, ok := h.sessions.Get(socketID)
	if !ok {
		return nil
	}
	receiverUserID := session.UserID

	// Step 1: Local ACK echo to the originating socket. Fires
	// UNCONDITIONALLY — even when every id is a duplicate. Every ack
	// gets a server response so the client's retry logic doesn't have
	// to distinguish "silently dropped" from "already seen." The echo
	// carries the FULL request list (not just the first-seen subset)
	// — it confirms receipt of the whole batch. Best-effort: emit
	// failure here does not abort the flow (the idempotency check
	// still needs to run for correct accounting).
	echo := directmessage.DirectMessageSeenAckEcho{
		ChatID:     payload.ChatID,
		MessageIDs: payload.MessageIDs,
	}
	if err := h.dispatch.EmitLocal(ctx, socketID, ackEnvelope{
		Event: event.DirectMessageSeenAck,
		Data:  echo,
	}); err != nil {
		slog.Warn("direct-message-seen-ack: echo emit failed",
			"socket_id", socketID,
			"message_count", len(payload.MessageIDs),
			"err", err,
		)
	}

	// Step 2: Atomic first-seen mask over the WHOLE batch in a single
	// Redis round-trip. mask[i] reports whether messageIDs[i] is the
	// first (SEEN, chat, message, user) claim. Reuses the same
	// MessageAckTracker as DELIVERED — only the AckType differs. The
	// Redis key namespaces by AckType, so DELIVERED and SEEN markers
	// for the same message coexist independently (a user normally ends
	// up with both, neither erasing the other).
	mask, err := h.tracker.MarkFirstBatch(
		ctx,
		directmessage.AckTypeSeen,
		payload.ChatID,
		receiverUserID,
		payload.MessageIDs,
	)
	if err != nil {
		// Transient Redis failure. Surface as INTERNAL_SERVER_ERROR
		// via the wrapper; the client's ack retry races through this
		// path again, and Redis-up resolves cleanly. The echo already
		// fired above.
		return fmt.Errorf("direct-message-seen-ack: mark-first-batch: %w", err)
	}

	// Step 3: collect the first-seen subset. mask is index-aligned
	// with payload.MessageIDs (we never reordered it), so firstIDs
	// preserves the original order. An intra-batch duplicate id is
	// marked first only on its first occurrence.
	firstIDs := collectFirstSeen(payload.MessageIDs, mask)
	if len(firstIDs) == 0 {
		// All ids were duplicates (other device / retry). The local
		// echo already fired; nothing to broadcast.
		// TODO(observability): increment a "seen_ack_duplicate_batch" counter.
		return nil
	}

	for range firstIDs {
		metrickit.MessageRead(ctx, "direct_message", "direct")
	}

	// Step 4: Fan ONE DIRECT_MESSAGE_SEEN (carrying all firstIDs) out
	// to the original sender's devices via the device-event substrate.
	// The MarkFirstBatch above is the idempotency gate; if the fanout
	// below silently no-ops (sender offline / device-resolution
	// failure / per-device dispatch failure), the markers remain set
	// and a client retry would skip this step — the right outcome: no
	// duplicate broadcasts from a retry; this single attempt is the
	// one shot.
	//
	// Per-device dispatch via the substrate (device_seq allocated ONCE
	// per device for the batched event, Kafka-persisted, then per-device
	// emit). Wire data carries {chatId, messageIds} + deviceEventSeq;
	// the broadcast event name (DIRECT_MESSAGE_SEEN, unsuffixed) is
	// unchanged.
	//
	// Best-effort: seenFanout.Dispatch returns nil for every handled
	// outcome (fire-and-forget by contract). We swallow the returned
	// nil-or-error defensively + continue.
	dispatchErr := h.seenFanout.Dispatch(ctx, directmessage.SeenDispatchInput{
		SenderID:         payload.SenderID,
		ReceiverDeviceID: session.DeviceID,
		ChatID:           payload.ChatID,
		MessageIDs:       firstIDs,
	})
	if dispatchErr != nil {
		// Defensive: the dispatcher contract says nil-only. If a
		// future implementation diverges, log + continue rather than
		// breaking the ACK handler flow.
		slog.Error("direct-message-seen-ack: seen fanout returned error (best-effort; ack flow continues)",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", payload.SenderID,
			"message_count", len(firstIDs),
			"err", dispatchErr,
		)
	}

	return nil
}

// collectFirstSeen returns the subset of ids whose index-aligned mask
// entry is true, preserving original order. mask MUST be aligned with
// ids (same length, positional) — the handler passes the exact slice
// it gave MarkFirstBatch, so alignment holds. A length mismatch is
// treated defensively as "nothing first" rather than risking an
// out-of-range read; the tracker already guards the length invariant.
func collectFirstSeen(ids []string, mask []bool) []string {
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

// ackEnvelope is the wire envelope every emit in this handler wraps
// its payload in. Same shape as the DELIVERED handler's envelope —
// {event, data} pinning the event name at the JSON level alongside
// the Socket.IO event name on the channel.
type ackEnvelope struct {
	Event string `json:"event"`
	Data  any    `json:"data"`
}

// decode pulls the first event argument out of Socket.IO's variadic
// args and unmarshals it into the batch DTO. Supports JSON objects or
// JSON.stringify (string / []byte).
//
// ROLLOUT COMPAT: a pre-batch client sending a single `messageId` (and
// no `messageIds`) is folded into a one-element MessageIDs so both
// wire shapes work during the migration. New clients send `messageIds`
// and the legacy field is ignored. Validation of the folded result
// happens downstream in the validator.
func decode(args []any) (directmessage.DirectChatSeenAckPayload, bool) {
	var p directmessage.DirectChatSeenAckPayload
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
func foldLegacyMessageID(p *directmessage.DirectChatSeenAckPayload) {
	if len(p.MessageIDs) == 0 && p.MessageID != "" {
		p.MessageIDs = []string{p.MessageID}
	}
	p.MessageID = ""
}
