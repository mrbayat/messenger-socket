// Package editdirectmessagedelivery is the application-layer
// per-device fanout for the RECEIVER-side of EDIT_DIRECT_MESSAGE.
// Emits to every connected device of the receiver, with each
// device receiving its own end-to-end-encrypted ciphertext.
//
// Structural twin of directmessagedelivery: same substrate flow
// (DeviceSequenceService allocates per-device monotonic device_seq;
// EventDispatcher fans out on the "message" Socket.IO channel; the
// transformer in wire.go maps the internal envelope to the legacy
// wire shape). The differences vs the SEND delivery dispatcher:
//
//   - Different substrate event type
//     (deviceevent.EventTypeDirectMessageEdited vs
//     EventTypeDirectMessageDelivered).
//   - Different internal payload type
//     (deviceevent.DirectMessageEditedPayload — minimal: no
//     messageType, no replyToMessageId, no isForward, no bucket,
//     no timestamp).
//   - Different wire event name (EDIT_DIRECT_MESSAGE vs
//     DIRECT_MESSAGE_DELIVERED).
//   - Different wire data shape (EditDirectMessageReceiverWirePayload
//     — 7 fields including deviceEventSeq).
//
// ENVELOPE FILTERING preserved from the SEND template: this
// dispatcher iterates the FULL Envelopes slice and SKIPS
// IsSenderCompanion == true entries (those go to the sibling
// editdirectmessagesendersync dispatcher with wire event
// EDIT_DIRECT_MESSAGE_SYNC). Both dispatchers seeing the full
// slice and filtering in their own loops is zero-allocation
// routing on the hot path.
//
// Persistence: none. Pure socket-side fanout, consistent with the
// outbox-removal phase. If product wants durable edit history, a
// separate phase introduces a dedicated mechanism.
package editdirectmessagedelivery

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.EditDirectMessageDeliveryDispatcher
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

// Dispatch fans the edit out to every RECEIVER device in
// in.Envelopes (IsSenderCompanion == false entries), with each
// device receiving its own ciphertext on its own device-room.
// Sender-companion envelopes (IsSenderCompanion == true) are
// skipped here; the sibling EditDirectMessageSenderSyncDispatcher
// handles those with wire event EDIT_DIRECT_MESSAGE_SYNC.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract.
func (s *Service) Dispatch(ctx context.Context, in directmessage.EditDeliveryDispatchInput) error {
	if len(in.Envelopes) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Envelopes))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Envelopes))

	for _, env := range in.Envelopes {
		if env.IsSenderCompanion {
			// Receiver-side dispatcher only — sender-companion
			// envelopes are routed by the sibling sender-sync
			// dispatcher under a different wire event name.
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			// Validation upstream should reject these; defensive
			// skip rather than building an "" room or emitting an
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
			return deviceevent.DirectMessageEditedPayload{
				MessageID:      in.MessageID,
				ChatID:         in.ChatID,
				ReceiverUserID: in.ReceiverUserID,
				SenderUserID:   in.SenderUserID,
				SenderDeviceID: in.SenderDeviceID,
				Ciphertext:     ct,
			}
		}
	}

	if len(deviceIDs) == 0 {
		// Every envelope was a sender-companion or blank — nothing
		// to dispatch on the receiver-side fanout.
		return nil
	}

	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageEdited,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toEditDirectMessageReceiverWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.ReceiverUserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.EditDirectMessageDeliveryDispatcher = (*Service)(nil)
