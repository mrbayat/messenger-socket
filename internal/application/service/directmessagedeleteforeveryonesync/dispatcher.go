// Package directmessagedeleteforeveryonesync is the application-
// layer implementation of
// directmessage.DirectMessageDeleteForEveryoneSyncDispatcher. It
// fans a "delete for everyone" tombstone out to BOTH the receiver's
// devices AND the sender's companion devices in a single inbound
// event. The originating device (the sender's authenticated device)
// is excluded.
//
// MIGRATED to the Phase 1 device-event substrate, with a per-event
// wire-shape transformer to preserve the legacy client contract.
// This dispatcher no longer touches port.Emitter or room.UserDevice
// directly. The fanout flows entirely through eventdispatcher.Service:
//
//   - One monotonic device_seq per target device (allocated by the
//     DeviceSequenceService via Redis INCR pipeline — ONE
//     round-trip for all devices, receiver-side + companion-side
//     mixed).
//   - "message" Socket.IO channel (project standard).
//   - deviceevent.DeviceRoom(deviceID) target rooms — note this is
//     device-only and intentionally user-agnostic. The IDENTIFY
//     handler joins every connected device (whether the sender's
//     own or the receiver's) into its own "device:{deviceID}"
//     room. The substrate emits per-device; the recipient is
//     whoever owns that device.
//   - deviceevent.DirectMessageDeletedForEveryonePayload as the
//     INTERNAL T; deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageDeletedForEveryoneWirePayload (see wire.go)
//     maps the internal envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_DELETED_FOR_EVERYONE", status:"success",
//      data:{deviceEventSeq, chatId, ciphertext, senderId,
//            senderDeviceId}}.
//     The wire event name, the existing data fields (chatId,
//     ciphertext, senderId, senderDeviceId), and their semantics
//     are UNCHANGED from the pre-migration contract; only
//     deviceEventSeq is added.
//
// IDENTICAL wire shape across both routing directions: receiver
// devices and sender-companion devices receive the SAME wire
// payload. The IsSenderCompanion routing flag is server-side-only
// (used here for originating-device exclusion + targetUserID
// defensive check) and never reaches the wire.
//
// Responsibilities preserved by this dispatcher (kept here rather
// than pushed into the generic EventDispatcher):
//
//   - Companion-gated originating-device exclusion: the originating
//     device is ALWAYS the sender's own authenticated device — it
//     can't be a receiver device (different user). The exclusion
//     check is GATED by IsSenderCompanion == true so a receiver
//     device that happens to share a deviceID string with the
//     sender's auth device (deviceIDs are per-user, not globally
//     unique) is NOT wrongly dropped.
//
//   - Defensive blank-field skip: empty deviceId/ciphertext entries
//     in the inbound list are dropped.
//
//   - targetUserID defensive check: an IsSenderCompanion entry with
//     empty SenderUserID, or a receiver entry with empty ReceiverID,
//     signals a malformed input from upstream — skip. Even though
//     the substrate's device-only room makes targetUserID moot for
//     ROUTING, preserving the legacy defensive behavior catches
//     producer bugs cleanly.
//
// Persistence: there is none on this path (Phase 1 substrate is
// fire-and-forget; offline devices are dropped). Phase 2 will add
// persistence inside the EventDispatcher; this dispatcher will not
// change.
//
// Sibling of the other migrated companion-fanout dispatchers
// (directmessageclearsync, directmessagedeletechatsync,
// directmessagedeleteformesync) — same migration shape: substrate
// dispatch + per-event transformer.
package directmessagedeleteforeveryonesync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements
// directmessage.DirectMessageDeleteForEveryoneSyncDispatcher on top
// of the substrate's EventDispatcher. Single dependency: the
// dispatcher. No direct Redis, no direct Socket.IO — matches the
// substrate's "business services depend on EventDispatcher only"
// rule.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the dispatcher.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Dispatch fans the delete-for-everyone tombstone out to BOTH the
// receiver's devices and the sender's companion devices via the
// substrate. Filters here (companion-gated exclusion + blank-skip +
// targetUserID defensive check), then hands the per-device
// payload-builder map to DispatchToDevices for batched sequence
// allocation + concurrent per-device emit. The transformer in
// wire.go maps the substrate envelope to the legacy wire shape
// before emit.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteForEveryoneSyncDispatchInput) error {
	if len(in.Messages) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Messages))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Messages))
	// DUAL-USER fanout: this dispatcher targets BOTH the sender's
	// own companion devices AND the receiver's devices in a single
	// call. Each device's owning user (for Phase 2 device_events
	// persistence) differs by IsSenderCompanion — built per-device
	// in the loop below, alongside the existing builders.
	deviceUserIDs := make(map[string]string, len(in.Messages))

	for _, msg := range in.Messages {
		// Companion-gated originating-device exclusion. The
		// originating device is the SENDER's authenticated device;
		// it cannot be a receiver device (different user). Gating
		// by IsSenderCompanion prevents wrongly dropping a receiver
		// device whose deviceID happens to match the sender's auth
		// deviceID — deviceIDs are per-user, not globally unique.
		if msg.IsSenderCompanion && in.OriginatingDeviceID != "" && msg.DeviceID == in.OriginatingDeviceID {
			continue
		}
		// Defensive — validation upstream should catch these.
		if msg.DeviceID == "" || msg.Ciphertext == "" {
			continue
		}
		// Defensive — an IsSenderCompanion entry with no
		// SenderUserID, or a receiver entry with no ReceiverID,
		// signals a malformed input. The substrate's device-only
		// room makes targetUserID irrelevant for routing, but
		// preserving the legacy skip catches producer bugs without
		// emitting payloads that would otherwise be semantically
		// orphaned.
		var targetUserID string
		if msg.IsSenderCompanion {
			targetUserID = in.SenderUserID
		} else {
			targetUserID = in.ReceiverID
		}
		if targetUserID == "" {
			continue
		}

		// Capture loop vars in the builder closure.
		dID := msg.DeviceID
		ct := msg.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		// Per-device owning user — companion devices belong to the
		// sender; receiver devices belong to the receiver.
		// targetUserID was already computed above.
		deviceUserIDs[dID] = targetUserID
		builders[dID] = func() any {
			return deviceevent.DirectMessageDeletedForEveryonePayload{
				ChatID:         in.ChatID,
				SenderID:       in.SenderUserID,
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     ct,
			}
		}
	}

	// If every entry was excluded (e.g., a single-device sender
	// submitted with only their own device in the array, no
	// receiver entries), there's nothing to dispatch.
	if len(deviceIDs) == 0 {
		return nil
	}

	// Transform the internal envelope into the legacy wire shape
	// the client expects. Substrate emits whatever the transformer
	// returns — the {event:"DIRECT_MESSAGE_DELETED_FOR_EVERYONE",
	// status:"success", data:{deviceEventSeq, chatId, ciphertext,
	// senderId, senderDeviceId}} contract preserved from before the
	// substrate migration. See wire.go for field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageDeletedForEveryone,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageDeletedForEveryoneWirePayload,
			DeviceUserIDs: deviceUserIDs,
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForEveryoneSyncDispatcher = (*Service)(nil)
