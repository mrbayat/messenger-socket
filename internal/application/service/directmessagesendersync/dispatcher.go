// Package directmessagesendersync is the application-layer
// implementation of directmessage.SenderDeviceSyncDispatcher. It
// fans the just-sent message out to the sender's OTHER devices —
// every device the same user has connected EXCEPT the one that
// originated the request — so a send from one device shows up
// instantly on the user's other devices (desktop, web, tablet,
// etc.). Multi-device-aware messengers (WhatsApp, Signal, iMessage)
// rely on this for cross-device consistency.
//
// Routing: this dispatcher iterates the FULL Envelopes slice and
// processes only IsSenderCompanion == true entries. Each such
// envelope's DeviceID identifies one of the sender's OWN devices;
// the ciphertext is routed to user:room:{senderUserId}:device:
// {deviceId} via the standard room builder. The sibling receiver
// dispatcher (directmessagedelivery) handles the IsSenderCompanion
// == false entries — both dispatchers see the full slice; routing
// is by the bool flag, not by pre-partitioning.
//
// Onion: depends on the application Emitter port and the domain
// room builder. The room builder is a package-level domain
// function (room.UserDevice) — not injected. No infrastructure
// imports.
package directmessagesendersync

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

// Service implements directmessage.SenderDeviceSyncDispatcher.
// Near-twin of the receiver-side directmessagedelivery.Service —
// same per-device fan-out pattern (struct-copy-then-mutate, N
// single-room emits, per-device failure isolation), different
// routing target (sender's own device rooms instead of the
// receiver's) and different filter direction
// (IsSenderCompanion == true instead of false).
type Service struct {
	emit port.Emitter
}

// NewService wires the dispatcher from its single dependency. The
// room builder lives in domain (room.UserDevice) and is imported
// directly — same convention as the receiver dispatcher; both
// dispatchers have exactly one injected dependency
// (port.Emitter).
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// Dispatch fans the message out to the sender's companion devices.
//
// Mirrors the receiver dispatcher's pattern:
//
//   - Base payload built ONCE outside the loop with every field
//     identical across devices; each iteration COPIES the base
//     (Go value semantics) and overrides only Ciphertext. Mutating
//     a shared struct in the loop is the aliasing trap — the
//     last-set ciphertext could be delivered to every device
//     depending on the adapter's marshal timing.
//   - One emit per device. Each device's ciphertext differs, so a
//     single multi-room broadcast can't fit (it would deliver one
//     ciphertext to every device room). N single-room emits is
//     the right shape for many-payloads-one-room-each.
//   - Per-device failure isolation: a per-device emit error logs +
//     continues. One transient adapter blip must not cascade to
//     the other devices. Best-effort by contract.
//   - OriginatingDeviceID exclusion: the device that submitted the
//     DIRECT_MESSAGE_SEND already has the message. Skip it.
//     When auth populates OriginatingDeviceID (currently the
//     authenticated session's deviceId), the exclusion is
//     effective. Empty OriginatingDeviceID makes the check a
//     harmless no-op.
//
// Returns nil in the steady state — the handler ignores the
// return value (best-effort contract).
func (s *Service) Dispatch(ctx context.Context, in directmessage.SenderDeviceSyncInput) error {
	if len(in.Envelopes) == 0 {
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
		// SenderDeviceID is the wire name for "which sender device
		// produced the message". In this dispatcher the same value
		// lives under in.OriginatingDeviceID — that name describes
		// its role here (the device to exclude from the companion
		// loop below). Both come from session.DeviceID via the
		// handler; reused directly rather than duplicating into a
		// separate input field.
		SenderDeviceID: in.OriginatingDeviceID,
	}

	for _, env := range in.Envelopes {
		if !env.IsSenderCompanion {
			// This envelope targets a RECEIVER device — the
			// sibling receiver dispatcher handles it. Skip here
			// so we don't route a receiver-bound ciphertext to a
			// sender's device room.
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			// Validation upstream should reject these; defensive
			// skip rather than building an "" room or emitting an
			// empty ciphertext.
			continue
		}
		if in.OriginatingDeviceID != "" && env.DeviceID == in.OriginatingDeviceID {
			// The submitting device already has the message —
			// don't echo it back. No-op while
			// OriginatingDeviceID is "" (pre-auth); effective
			// once auth populates it from the authenticated
			// socket session.
			continue
		}

		// Struct copy — each iteration gets an independent payload.
		payload := base
		payload.Ciphertext = env.Ciphertext

		// SENDER's own device room — note: senderUserID, NOT
		// receiverUserID. This is the only structural difference
		// from the receiver dispatcher's per-envelope routing.
		target := room.UserDevice(in.SenderUserID, env.DeviceID)

		// Reuses EventDirectMessageDelivered: same wire shape as
		// the receiver-side delivery. The client distinguishes
		// "a message arrived for me" from "my own message synced
		// from another device" by comparing payload.senderUserId
		// against its own user ID. If product later wants a
		// distinct event name for companion sync, that's an
		// additive change (new constant + change one line); the
		// rest of this dispatcher stays.
		if err := s.emit.EmitToRooms(
			ctx,
			[]string{target},
			response.Success(event.DirectMessageDelivered, payload),
		); err != nil {
			// TODO(observability): log + metric the per-device
			// emit failure with sender + device + message IDs.
			// Continue iterating so other companion devices still
			// receive the sync — one device's adapter blip must
			// NOT cascade.
			fmt.Fprintf(os.Stderr,
				"direct-message-sender-sync: emit failed: sender=%s device=%s message=%s err=%v\n",
				in.SenderUserID, env.DeviceID, in.MessageID, err,
			)
			continue
		}
	}

	return nil
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.SenderDeviceSyncDispatcher = (*Service)(nil)
