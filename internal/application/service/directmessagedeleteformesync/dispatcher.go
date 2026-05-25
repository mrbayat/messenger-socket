// Package directmessagedeleteformesync is the application-layer
// implementation of
// directmessage.DirectMessageDeleteForMeSyncDispatcher. It fans a
// "delete for me" tombstone out to the originating user's COMPANION
// devices — every device the same user has connected EXCEPT the one
// that submitted the request.
//
// MIGRATED to the Phase 1 device-event substrate, with a per-event
// wire-shape transformer to preserve the legacy client contract.
// This dispatcher no longer touches port.Emitter or room.UserDevice
// directly. The fanout flows entirely through eventdispatcher.Service:
//
//   - One monotonic device_seq per target device (allocated by the
//     DeviceSequenceService via Redis INCR pipeline — ONE
//     round-trip for all devices).
//   - "message" Socket.IO channel (project standard).
//   - deviceevent.DeviceRoom(deviceID) target rooms (the IDENTIFY
//     handler joins each device into this room on connect).
//   - deviceevent.DirectMessageDeletedForMePayload as the INTERNAL T;
//     deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageDeletedForMeWirePayload (see wire.go) maps the
//     internal envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_DELETED_FOR_ME", status:"success",
//      data:{deviceEventSeq, chatId, ciphertext, senderDeviceId}}.
//     The wire event name, the existing data fields (chatId,
//     ciphertext, senderDeviceId), and their semantics are
//     UNCHANGED from the pre-migration contract; only
//     deviceEventSeq is added.
//
// Responsibilities preserved by this dispatcher (kept here rather
// than pushed into the generic EventDispatcher):
//
//   - Originating-device exclusion: the submitting device already
//     applied the deletion locally — filter it out of the device
//     list BEFORE handing to DispatchToDevices. The generic
//     dispatcher emits to whatever devices it's given; originating-
//     device semantics is an application concern, not a transport
//     concern.
//
//   - Defensive blank-field skip: empty deviceId/ciphertext entries
//     in the inbound list are dropped (validation upstream should
//     catch these; this is the second line of defense).
//
// Persistence: there is none on this path (Phase 1 substrate is
// fire-and-forget; offline devices are dropped). Phase 2 will add
// persistence inside the EventDispatcher; this dispatcher will not
// change.
//
// Sibling of directmessageclearsync.Service and
// directmessagedeletechatsync.Service — same migration shape:
// substrate dispatch + per-event transformer.
package directmessagedeleteformesync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.DirectMessageDeleteForMeSyncDispatcher
// on top of the substrate's EventDispatcher. Single dependency: the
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

// Dispatch fans the delete-for-me tombstone out to the user's
// companion devices via the substrate. Filters the originating
// device + blank entries here (application-layer semantics), then
// hands the per-device payload-builder map to DispatchToDevices for
// batched sequence allocation + concurrent per-device emit. The
// transformer in wire.go maps the substrate envelope to the legacy
// wire shape before emit.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteForMeSyncDispatchInput) error {
	if len(in.Messages) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Messages))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Messages))

	for _, msg := range in.Messages {
		// Originating-device exclusion. The submitting device
		// already applied the deletion locally; echoing it back
		// would be a no-op duplicate.
		if in.OriginatingDeviceID != "" && msg.DeviceID == in.OriginatingDeviceID {
			continue
		}
		// Defensive — validation upstream should catch these.
		if msg.DeviceID == "" || msg.Ciphertext == "" {
			continue
		}

		// Capture loop vars in the builder closure.
		dID := msg.DeviceID
		ct := msg.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		builders[dID] = func() any {
			return deviceevent.DirectMessageDeletedForMePayload{
				ChatID:         in.ChatID,
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     ct,
			}
		}
	}

	// If every entry was excluded (e.g., a single-device user
	// submitted a delete with only their own device in the array),
	// there's nothing to dispatch.
	if len(deviceIDs) == 0 {
		return nil
	}

	// Transform the internal envelope into the legacy wire shape
	// the client expects. Substrate emits whatever the transformer
	// returns — the {event:"DIRECT_MESSAGE_DELETED_FOR_ME",
	// status:"success", data:{deviceEventSeq, chatId, ciphertext,
	// senderDeviceId}} contract preserved from before the substrate
	// migration. See wire.go for field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageDeletedForMe,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageDeletedForMeWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.UserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteForMeSyncDispatcher = (*Service)(nil)
