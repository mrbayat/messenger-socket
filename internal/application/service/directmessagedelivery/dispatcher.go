// Package directmessagedelivery is the application-layer per-device
// fan-out for DIRECT_MESSAGE_DELIVERED — the RECEIVER-side fanout
// of DIRECT_MESSAGE_SEND. Emits to every connected device of the
// receiver, with each device receiving its own end-to-end-encrypted
// ciphertext.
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
//   - deviceevent.DirectMessageDeliveredPayload as the INTERNAL T
//     (SHARED with the sender-companion dispatcher);
//     deviceevent.DeviceEvent as the INTERNAL envelope.
//   - toDirectMessageDeliveredWirePayload (see wire.go) maps the
//     internal envelope to the public wire shape:
//     {event:"DIRECT_MESSAGE_DELIVERED", status:"success",
//      data:{deviceEventSeq, messageId, messageType, ..., ciphertext}}.
//     The wire event name, every existing data field, and their
//     semantics are UNCHANGED from the pre-migration contract;
//     only deviceEventSeq is added.
//
// ENVELOPE FILTERING preserved from the prior implementation:
// this dispatcher iterates the FULL in.Envelopes slice and SKIPS
// IsSenderCompanion == true entries — those are the sibling
// directmessagesendersync.Service's job (routes to the sender's
// own device rooms with event name DIRECT_MESSAGE_SYNC). Both
// dispatchers seeing the full slice and filtering in their own
// loops is zero-allocation routing (no intermediate partitioned
// slices on the hot path).
//
// Persistence: there is none on this path (Phase 1 substrate is
// fire-and-forget; offline devices are dropped). Future phases
// will add persistence inside the EventDispatcher; this dispatcher
// will not change.
package directmessagedelivery

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.DirectMessageDeliveryDispatcher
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

// Dispatch fans the delivery event out to every RECEIVER device in
// in.Envelopes (IsSenderCompanion == false entries), with each
// device receiving its own ciphertext on its own device-room.
// Sender-companion envelopes (IsSenderCompanion == true) are
// skipped here; the sibling SenderDeviceSyncDispatcher handles
// those with event name DIRECT_MESSAGE_SYNC.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, same as the prior
// implementation.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeliveryDispatchInput) error {
	if len(in.Envelopes) == 0 {
		// Validation upstream ensures Envelopes is non-empty; this
		// guard is defensive against future callers that bypass the
		// validator. A zero-envelope delivery is a no-op, not an
		// error.
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Envelopes))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Envelopes))

	for _, env := range in.Envelopes {
		if env.IsSenderCompanion {
			// This envelope targets one of the SENDER's own
			// companion devices — the sibling
			// SenderDeviceSyncDispatcher handles it. Skip here so
			// we don't route a sender-bound ciphertext on the
			// receiver-side event name (wrong recipient
			// classification).
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			// Validation upstream should reject these; defensive
			// skip rather than building an "" room or emitting
			// empty ciphertext.
			continue
		}

		// Capture loop vars in the builder closure. The invariant
		// fields are captured from `in` once per Dispatch call;
		// only Ciphertext varies per device.
		dID := env.DeviceID
		ct := env.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		builders[dID] = func() any {
			return deviceevent.DirectMessageDeliveredPayload{
				MessageID:        in.MessageID,
				MessageType:      string(in.MessageType),
				ReplyToMessageID: in.ReplyToMessageID,
				IsForward:        in.IsForward,
				ChatID:           in.ChatID,
				Timestamp:        in.Timestamp,
				ReceiverUserID:   in.ReceiverUserID,
				SenderUserID:     in.SenderUserID,
				SenderDeviceID:   in.SenderDeviceID,
				DisplayName:      in.DisplayName,
				Ciphertext:       ct,
			}
		}
	}

	if len(deviceIDs) == 0 {
		// Every envelope was a sender-companion or blank — nothing
		// to dispatch on the receiver-side fanout.
		return nil
	}

	// Transform the internal envelope into the legacy wire shape
	// the client expects. Substrate emits whatever the transformer
	// returns — the {event:"DIRECT_MESSAGE_DELIVERED",
	// status:"success", data:{...12 fields including
	// deviceEventSeq}} contract preserved from before the substrate
	// migration. See wire.go for field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageDelivered,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageDeliveredWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.ReceiverUserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeliveryDispatcher = (*Service)(nil)
