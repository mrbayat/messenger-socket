// Package directmessagedelivery is the application-layer per-device
// fan-out for DIRECT_MESSAGE_DELIVERED. Receives a fully-resolved
// DeliveryDispatchInput (server messageId + per-device ciphertexts)
// and emits one DIRECT_MESSAGE_DELIVERED frame per device, targeted
// at that device's per-device subscription room.
//
// Onion: depends only on the domain (directmessage payload + room
// builder + event constants) and the application Emitter port. No
// infrastructure imports.
package directmessagedelivery

import (
	"context"
	"fmt"
	"os"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/chat/room"
	"socket-gateway-service/internal/domain/event"
)

// Service implements directmessage.DirectMessageDeliveryDispatcher.
// Stateless once constructed; safe for concurrent use across
// goroutines.
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency.
// The room builder lives in domain (room.UserDevice) and is
// imported directly — same convention as other consumers that
// reach into the room namer.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the delivery event out to every RECEIVER device in
// in.Envelopes (IsSenderCompanion == false entries), with each
// device receiving its own ciphertext on its own room. Sender-
// companion envelopes (IsSenderCompanion == true) are skipped here;
// the sibling SenderDeviceSyncDispatcher handles those.
//
// Implementation notes:
//
//   - The base payload is built ONCE outside the loop with every
//     field that's identical across devices. Each iteration then
//     COPIES the base via Go value semantics (`payload := base`)
//     and overrides Ciphertext on the copy. Mutating a single
//     shared struct and re-broadcasting would be the aliasing
//     trap — depending on the adapter's marshal timing the
//     last-set ciphertext could be delivered to every device.
//     Struct copy guarantees per-device independence.
//
//   - One emit per device. Each device's ciphertext is different,
//     so a multi-room broadcast with a single payload doesn't fit
//     (it would deliver one ciphertext to every device room). The
//     established multi-room batch primitive is the right tool
//     for one-payload-many-rooms; THIS shape is many-payloads-
//     one-room-each.
//
//   - Per-device failure isolation: a BroadcastToRooms / EmitToRooms
//     error for ONE device does not abort the loop. The handler's
//     contract is best-effort delivery; offline-sync (TODO below)
//     covers any device that missed live delivery. Letting a
//     single device's transient adapter blip drop subsequent
//     devices' frames would amplify the failure.
//
//   - Dispatch returns nil in the steady state. The handler ignores
//     the return value; a non-nil return would trigger the
//     WithErrorRecovery wrapper to emit INTERNAL_SERVER_ERROR to
//     the sender — wrong response for a single-device delivery
//     hiccup. Non-nil is reserved for genuinely unexpected
//     failures (currently no such path exists).
//
// TODO: persist undelivered direct message events for offline
// synchronization. When a target device-room has no active socket
// subscriber, the per-device emit reaches an empty room and the
// delivery is dropped for that device. Future phase: queue/persist
// per (receiverUserId, deviceId, messageId) with a TTL
// (e.g., 24h) and replay on next per-device connect. Per-device,
// not per-user — multi-device clients converge independently.
//
// Envelope routing: this dispatcher iterates the FULL in.Envelopes
// slice and SKIPS IsSenderCompanion == true entries. Those entries
// are the sibling SenderDeviceSyncDispatcher's job (routes to the
// sender's own device rooms). Both dispatchers seeing the full
// slice and filtering in their own loops is zero-allocation routing
// — no intermediate partitioned slices on the hot path.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeliveryDispatchInput) error {
	if len(in.Envelopes) == 0 {
		// Validation upstream ensures Envelopes is non-empty; this
		// guard is defensive against future callers that bypass the
		// validator. A zero-envelope delivery is a no-op, not an
		// error.
		return nil
	}

	base := directmessage.DirectMessageDeliveredEvent{
		MessageID:        in.MessageID,
		MessageType:      in.MessageType,
		ReplyToMessageID: in.ReplyToMessageID,
		IsForward:        in.IsForward,
		ChatID:           in.ChatID,
		Bucket:           in.Bucket,
		Timestamp:        in.Timestamp,
		ReceiverUserID:   in.ReceiverUserID,
		SenderUserID:     in.SenderUserID,
	}

	for _, env := range in.Envelopes {
		if env.IsSenderCompanion {
			// This envelope targets one of the SENDER's own
			// companion devices — the sibling
			// SenderDeviceSyncDispatcher handles it. Skip here so
			// we don't route a sender-bound ciphertext to a
			// receiver-device room (wrong recipient, broken E2EE).
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			// Validation upstream should reject these; defensive skip
			// rather than building an "" room or emitting empty
			// ciphertext.
			continue
		}

		// STRUCT COPY (Go value semantics) — each iteration gets an
		// independent payload. Mutating .Ciphertext on the copy
		// does NOT affect base or any other iteration's payload.
		payload := base
		payload.Ciphertext = env.Ciphertext

		target := room.UserDevice(in.ReceiverUserID, env.DeviceID)

		// One EmitToRooms call per device, single-element rooms
		// slice. The standard envelope wrapping (response.Success)
		// places the payload under `data` and pins the event name
		// — every receiver client sees:
		//
		//   { event: "DIRECT_MESSAGE_DELIVERED",
		//     status: "success",
		//     data:  { messageId, ..., ciphertext } }
		//
		// matching the wire shape every other broadcast event in
		// this codebase produces.
		fmt.Println("DirectMessageDelivered aaa: ", payload)
		if err := s.emit.EmitToRooms(
			ctx,
			[]string{target},
			response.Success(event.DirectMessageDelivered, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device emit
			// failure. Carry deviceID + receiverUserID + messageID
			// in the log context. Continue iterating so other
			// devices still receive the message — a single device's
			// adapter blip must NOT cascade to the others.
			fmt.Fprintf(os.Stderr,
				"direct-message-delivery: emit failed: receiver=%s device=%s message=%s err=%v\n",
				in.ReceiverUserID, env.DeviceID, in.MessageID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion that Service satisfies the domain
// interface. Catches accidental interface drift at build time.
var _ directmessage.DirectMessageDeliveryDispatcher = (*Service)(nil)
