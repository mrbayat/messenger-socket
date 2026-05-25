// Package editdirectmessagesendersync is the application-layer
// implementation of directmessage.EditDirectMessageSenderSyncDispatcher.
// It fans the just-edited message out to the sender's OTHER devices
// — every device the same user has connected EXCEPT the one that
// originated the edit request — so an edit from one device shows
// up instantly on the user's other devices.
//
// Structural twin of directmessagesendersync: same substrate flow
// (DeviceSequenceService allocates per-device monotonic device_seq;
// EventDispatcher fans out on the "message" channel; the transformer
// in wire.go produces the public wire shape).
//
// CRITICAL block-check asymmetry preserved from the SEND template:
// the upstream handler runs this dispatcher REGARDLESS of the
// block-check outcome (the receiver may have blocked the sender,
// but the sender's own other devices still need to know the sender
// edited their message). The handler-level guard is the only
// "skip the receiver fanout" gate; THIS dispatcher always runs.
//
// ENVELOPE FILTERING preserved from the SEND template: iterates the
// FULL Envelopes slice and processes only IsSenderCompanion == true
// entries. Receiver envelopes (IsSenderCompanion == false) are
// skipped here; the sibling EditDirectMessageDeliveryDispatcher
// handles those with wire event EDIT_DIRECT_MESSAGE.
//
// ORIGINATING-DEVICE EXCLUSION preserved: the device that submitted
// the EDIT_DIRECT_MESSAGE request already has the edit. The loop
// skips it via the OriginatingDeviceID match.
package editdirectmessagesendersync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements directmessage.EditDirectMessageSenderSyncDispatcher
// on top of the substrate's EventDispatcher. Single dependency: the
// dispatcher.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the dispatcher.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Dispatch fans the edit out to the sender's companion devices
// (IsSenderCompanion == true entries in in.Envelopes), excluding
// the originating device. Receiver envelopes are skipped here;
// the sibling EditDirectMessageDeliveryDispatcher handles those.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract.
func (s *Service) Dispatch(ctx context.Context, in directmessage.EditSenderDeviceSyncInput) error {
	if len(in.Envelopes) == 0 {
		return nil
	}

	deviceIDs := make([]string, 0, len(in.Envelopes))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Envelopes))

	for _, env := range in.Envelopes {
		if !env.IsSenderCompanion {
			// This envelope targets a RECEIVER device — handled by
			// the sibling EditDirectMessageDeliveryDispatcher.
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			// Defensive skip — validator should have rejected
			// upstream.
			continue
		}
		if in.OriginatingDeviceID != "" && env.DeviceID == in.OriginatingDeviceID {
			// The submitting device already has the edit — don't
			// echo it back.
			continue
		}

		// Capture loop vars in the builder closure.
		dID := env.DeviceID
		ct := env.Ciphertext
		deviceIDs = append(deviceIDs, dID)
		builders[dID] = func() any {
			return deviceevent.DirectMessageEditedPayload{
				MessageID:      in.MessageID,
				ChatID:         in.ChatID,
				ReceiverUserID: in.ReceiverUserID,
				SenderUserID:   in.SenderUserID,
				// SenderDeviceID sourced from OriginatingDeviceID —
				// same value as session.DeviceID, named for its
				// role in the exclusion loop above.
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     ct,
			}
		}
	}

	if len(deviceIDs) == 0 {
		// Every envelope was a receiver, blank, or the originating
		// device — nothing to dispatch on the companion fanout.
		return nil
	}

	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageEditSync,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toEditDirectMessageCompanionWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.SenderUserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.EditDirectMessageSenderSyncDispatcher = (*Service)(nil)
