// Package directmessagedeletechatsync is the application-layer
// implementation of
// directmessage.DirectMessageDeleteChatSyncDispatcher. It fans a
// "delete this direct chat" operation out to the originating user's
// COMPANION devices — every device the same user has connected
// EXCEPT the one that submitted the request.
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
//   - deviceevent.DirectMessageChatDeletedPayload as the INTERNAL T;
//     deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageChatDeletedWirePayload (see wire.go) maps the
//     internal envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_CHAT_DELETED", status:"success",
//      data:{deviceEventSeq, ciphertext, senderDeviceId}}.
//     The wire event name, the existing data fields (ciphertext +
//     senderDeviceId), and their semantics are UNCHANGED from the
//     pre-migration contract; only deviceEventSeq is added.
//
// Responsibilities preserved by this dispatcher (kept here rather
// than pushed into the generic EventDispatcher):
//
//   - Originating-device exclusion: the submitting device already
//     applied the chat-delete locally — filter it out of the device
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
// Sibling of directmessageclearsync.Service — same migration shape:
// substrate dispatch + per-event transformer.
package directmessagedeletechatsync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.DirectMessageDeleteChatSyncDispatcher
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

// Dispatch fans the chat-delete sync out to the user's companion
// devices via the substrate. Filters the originating device + blank
// entries here (application-layer semantics), then hands the
// per-device payload-builder map to DispatchToDevices for batched
// sequence allocation + concurrent per-device emit. The transformer
// in wire.go maps the substrate envelope to the legacy wire shape
// before emit.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeleteChatSyncDispatchInput) error {
	if len(in.Ciphertexts) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Ciphertexts))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Ciphertexts))

	for _, item := range in.Ciphertexts {
		// Originating-device exclusion. The submitting device
		// already applied the chat-delete locally; echoing it back
		// would be a duplicate. Application-layer concern — the
		// generic EventDispatcher doesn't know about originating
		// semantics.
		if in.OriginatingDeviceID != "" && item.DeviceID == in.OriginatingDeviceID {
			continue
		}
		// Defensive — validation upstream should catch these.
		if item.DeviceID == "" || item.Ciphertext == "" {
			continue
		}

		// Capture loop vars in the builder closure.
		dID := item.DeviceID
		ct := item.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		builders[dID] = func() any {
			return deviceevent.DirectMessageChatDeletedPayload{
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
	// returns — the {event:"DIRECT_MESSAGE_CHAT_DELETED",
	// status:"success", data:{deviceEventSeq, ciphertext,
	// senderDeviceId}} contract preserved from before the substrate
	// migration. See wire.go for field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageChatDeleted,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageChatDeletedWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.UserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeleteChatSyncDispatcher = (*Service)(nil)
