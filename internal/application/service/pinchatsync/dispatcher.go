// Package pinchatsync is the application-layer implementation of
// pinchat.PinChatSyncDispatcher. It fans a "pin chat" operation
// out to the originating user's COMPANION devices — every device
// the same user has connected EXCEPT the one that submitted the
// request.
//
// Structural twin of directmessageclearsync: same substrate flow
// (DeviceSequenceService allocates per-device monotonic device_seq;
// EventDispatcher fans out on the "message" channel; the transformer
// in wire.go produces the public wire shape). The differences vs
// clear-sync are exactly:
//
//   - Different substrate event type (EventTypeChatPinned vs
//     EventTypeDirectMessageCleared).
//   - Different internal payload type (ChatPinnedPayload vs
//     DirectMessageClearedPayload).
//   - Different wire event name (PIN_CHAT_SYNC vs
//     DIRECT_MESSAGE_CLEAR_SYNC).
//
// Everything else — originating-device exclusion, defensive blank
// skip, per-device builder Map, single timestamp shared across the
// fanout, fire-and-forget semantics, Phase 2 persistence,
// Phase 3 replay — is identical.
package pinchatsync

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/pinchat"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service implements pinchat.PinChatSyncDispatcher on top of the
// substrate's EventDispatcher. Single dependency: the dispatcher.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the dispatcher.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Dispatch fans the pin-chat sync out to the user's companion
// devices via the substrate. Filters the originating device + blank
// entries here (application-layer semantics), then hands the
// per-device payload-builder map to DispatchToDevices for batched
// sequence allocation + concurrent per-device emit + Phase 2
// persistence.
//
// Fire-and-forget: per-device failures are isolated inside the
// substrate (logged + continued). This method returns nil even on
// per-device errors — best-effort by contract, matching the
// clear-sync sibling.
func (s *Service) Dispatch(ctx context.Context, in pinchat.PinChatSyncDispatchInput) error {
	if len(in.Ciphertexts) == 0 {
		return nil
	}

	// Single timestamp for every per-device payload — consistent
	// view of "when the pin happened" across all recipients. The
	// substrate also stamps the envelope's CreatedAt at dispatch
	// time; PinnedAt is the application-level "when the pin
	// occurred". Today they coincide; future phases that buffer +
	// replay may diverge them.
	pinnedAt := time.Now().UnixMilli()

	deviceIDs := make([]string, 0, len(in.Ciphertexts))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.Ciphertexts))

	for _, item := range in.Ciphertexts {
		// Originating-device exclusion. The submitting device
		// already applied the pin locally; echoing it back would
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
			return deviceevent.ChatPinnedPayload{
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     ct,
				PinnedAt:       pinnedAt,
			}
		}
	}

	// If every entry was excluded (e.g., a single-device user
	// submitted a pin with only their own device in the array),
	// there's nothing to dispatch.
	if len(deviceIDs) == 0 {
		return nil
	}

	// Transform the internal envelope into the legacy wire shape
	// the client expects. Substrate emits whatever the transformer
	// returns — the {event:"PIN_CHAT_SYNC", status:"success",
	// data: {deviceEventSeq, senderDeviceId, ciphertext}} contract.
	// See wire.go for the field-mapping details.
	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeChatPinned,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toPinChatSyncWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.UserID),
		},
	)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ pinchat.PinChatSyncDispatcher = (*Service)(nil)
