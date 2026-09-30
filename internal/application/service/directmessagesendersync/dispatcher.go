// Package directmessagesendersync is the application-layer
// implementation of directmessage.SenderDeviceSyncDispatcher. It
// fans the just-sent message out to the sender's OTHER devices —
// every device the same user has connected EXCEPT the one that
// originated the request — so a send from one device shows up
// instantly on the user's other devices (desktop, web, tablet,
// etc.). Multi-device-aware messengers (WhatsApp, Signal, iMessage)
// rely on this for cross-device consistency.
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
//   - deviceevent.DeviceRoom(deviceID) target rooms — device-only;
//     the IDENTIFY handler joins every connected device into its
//     own "device:{deviceID}" room.
//   - deviceevent.DirectMessageSyncPayload as the INTERNAL T (the
//     receiver-side DirectMessageDeliveredPayload plus canSeen);
//     deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageSyncWirePayload (see wire.go) maps the internal
//     envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_SYNC", status:"success",
//      data:{deviceEventSeq, messageId, messageType, ..., ciphertext}}.
//     The wire event name, every existing data field, and their
//     semantics are UNCHANGED from the pre-migration contract;
//     only deviceEventSeq is added.
//
// ENVELOPE FILTERING preserved from the prior implementation:
// this dispatcher iterates the FULL in.Envelopes slice and
// processes only IsSenderCompanion == true entries. Each such
// envelope's DeviceID identifies one of the sender's OWN devices.
// The sibling receiver dispatcher (directmessagedelivery) handles
// the IsSenderCompanion == false entries — both dispatchers see
// the full slice; routing is by the bool flag, not by
// pre-partitioning.
//
// ORIGINATING-DEVICE EXCLUSION preserved: the device that submitted
// the DIRECT_MESSAGE_SEND already has the message, so it is excluded
// from the companion fanout. No-op while OriginatingDeviceID is ""
// (pre-auth); effective once auth populates it from the
// authenticated socket session.
//
// Persistence: none on this path (Phase 1 substrate is
// fire-and-forget; offline devices are dropped). Future phases
// will add persistence inside the EventDispatcher; this dispatcher
// will not change.
package directmessagesendersync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.SenderDeviceSyncDispatcher on
// top of the substrate's EventDispatcher. Single dependency: the
// dispatcher. No direct Redis, no direct Socket.IO — matches the
// substrate's "business services depend on EventDispatcher only"
// rule, and matches the structural pattern of every other migrated
// dispatcher in this codebase (clear-sync, delete-chat-sync,
// delete-for-me-sync, delete-for-everyone-sync, delivery).
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the dispatcher.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Dispatch fans the message out to the sender's companion devices
// (IsSenderCompanion == true entries in in.Envelopes), with each
// device receiving its own ciphertext on its own device-room.
// Receiver envelopes (IsSenderCompanion == false) are skipped here;
// the sibling DirectMessageDeliveryDispatcher handles those with
// event name DIRECT_MESSAGE_DELIVERED.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
func (s *Service) Dispatch(ctx context.Context, in directmessage.SenderDeviceSyncInput) error {
	if len(in.Envelopes) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Envelopes))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Envelopes))

	for _, env := range in.Envelopes {
		if !env.IsSenderCompanion {
			// This envelope targets a RECEIVER device — the sibling
			// DirectMessageDeliveryDispatcher handles it. Skip here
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
			// The submitting device already has the message — don't
			// echo it back. No-op while OriginatingDeviceID is ""
			// (pre-auth); effective once auth populates it from the
			// authenticated socket session.
			continue
		}

		// Capture loop vars in the builder closure. The invariant
		// fields are captured from `in` once per Dispatch call; only
		// Ciphertext varies per device. SenderDeviceID is sourced
		// from in.OriginatingDeviceID — the same value the legacy
		// implementation used, which describes "which sender device
		// produced the message" in the wire payload.
		dID := env.DeviceID
		ct := env.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		builders[dID] = func() any {
			return deviceevent.DirectMessageSyncPayload{
				DirectMessageDeliveredPayload: deviceevent.DirectMessageDeliveredPayload{
					MessageID:        in.MessageID,
					MessageType:      string(in.MessageType),
					ReplyToMessageID: in.ReplyToMessageID,
					IsForward:        in.IsForward,
					ChatID:           in.ChatID,
					Timestamp:        in.Timestamp,
					ReceiverUserID:   in.ReceiverUserID,
					SenderUserID:     in.SenderUserID,
					SenderDeviceID:   in.OriginatingDeviceID,
					Ciphertext:       ct,
				},
				CanSeen: in.CanSeen,
			}
		}
	}

	if len(deviceIDs) == 0 {
		// Every envelope was a receiver, blank, or the originating
		// device — nothing to dispatch on the sender-companion fanout.
		return nil
	}

	// Transform the internal envelope into the legacy wire shape the
	// client expects. Substrate emits whatever the transformer
	// returns — the {event:"DIRECT_MESSAGE_SYNC", status:"success",
	// data:{...12 fields including deviceEventSeq}} contract
	// preserved from before the substrate migration. See wire.go for
	// field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageSync,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageSyncWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.SenderUserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.SenderDeviceSyncDispatcher = (*Service)(nil)
