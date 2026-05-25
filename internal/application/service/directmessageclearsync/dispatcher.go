// Package directmessageclearsync is the application-layer
// implementation of directmessage.DirectMessageClearSyncDispatcher.
// It fans a "clear chat" operation out to the originating user's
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
//   - deviceevent.DeviceRoom(deviceID) target rooms.
//   - deviceevent.DirectMessageClearedPayload as the INTERNAL T;
//     deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageClearSyncWirePayload (see wire.go) maps the
//     internal envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_CLEAR_SYNC", status:"success",
//      data:{deviceEventSeq, senderDeviceId, ciphertext}}.
//     The substrate emits the transformer's output verbatim;
//     internal substrate fields (event_type, created_at, metadata)
//     never reach the wire for this event.
//
// Responsibilities preserved by this dispatcher (kept here rather
// than pushed into the generic EventDispatcher):
//
//   - Originating-device exclusion: the submitting device already
//     applied the clear locally — filter it out of the device list
//     BEFORE handing to DispatchToDevices. The generic dispatcher
//     emits to whatever devices it's given; originating-device
//     semantics is an application concern, not a transport concern.
//
//   - Defensive blank-field skip: an empty deviceId or ciphertext
//     in the inbound list is dropped (validation upstream should
//     catch these; this is the second line of defense).
//
// Persistence: there is none on this path (Phase 1 substrate is
// fire-and-forget; offline devices are dropped). Phase 2 will add
// persistence inside the EventDispatcher; this dispatcher will not
// change.
package directmessageclearsync

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.DirectMessageClearSyncDispatcher
// on top of the substrate's EventDispatcher. Single dependency:
// the dispatcher. No direct Redis, no direct Socket.IO — matches
// the substrate's "business services depend on EventDispatcher
// only" rule.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the dispatcher.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Dispatch fans the clear-chat sync out to the user's companion
// devices via the substrate. Filters the originating device + blank
// entries here (application-layer semantics), then hands the
// per-device payload-builder map to DispatchToDevices for batched
// sequence allocation + concurrent per-device emit.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
//
// PERSISTENT STATE TRANSITION: the chat clear is a client state
// change, NOT an ephemeral protocol event. The substrate's
// per-device device_seq + envelope shape make this clear on the
// wire (and in Phase 2+, the persistence layer will let offline
// devices replay missed clears on reconnect).
func (s *Service) Dispatch(ctx context.Context, in directmessage.ClearSyncDispatchInput) error {
	if len(in.Ciphertexts) == 0 {
		return nil
	}

	// Single timestamp for every per-device payload — consistent
	// view of "when the clear happened" across all recipients. The
	// substrate also stamps the envelope's CreatedAt at dispatch
	// time; ClearedAt is the application-level "when the clear
	// occurred" (could diverge in future phases that buffer +
	// replay; today they coincide).
	clearedAt := time.Now().UnixMilli()

	deviceIDs := make([]string, 0, len(in.Ciphertexts))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Ciphertexts))

	for _, item := range in.Ciphertexts {
		// Originating-device exclusion. The submitting device
		// already applied the clear locally; echoing it back would
		// be a duplicate. Application-layer concern — the generic
		// EventDispatcher doesn't know about originating semantics.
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
			return deviceevent.DirectMessageClearedPayload{
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     ct,
				ClearedAt:      clearedAt,
			}
		}
	}

	// If every entry was excluded (e.g., a single-device user
	// submitted a clear with only their own device in the array),
	// there's nothing to dispatch.
	if len(deviceIDs) == 0 {
		return nil
	}

	// Transform the internal envelope into the legacy wire shape
	// the client expects. Substrate emits whatever the transformer
	// returns — the {event, status, data: {deviceEventSeq,
	// senderDeviceId, ciphertext}} contract from before the
	// substrate migration. See wire.go for the field-mapping
	// details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageCleared,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageClearSyncWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.UserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageClearSyncDispatcher = (*Service)(nil)
