// Package devicemessage is an EXAMPLE integration showing how
// business services consume the Phase 1 device-event dispatch
// substrate. It is NOT a full message-business implementation —
// no persistence, no validation, no idempotency, no real
// encryption. The point is to demonstrate:
//
//   - Business services depend on the EventDispatcher (NOT on
//     port.Cache for INCR, NOT on port.DeviceEventEmitter, NOT on
//     the Socket.IO server). One import: the dispatcher.
//
//   - Per-device fanout uses payload-builders: same logical event,
//     DIFFERENT ciphertext per device. The builder shape (zero-arg
//     function returning the payload) preserves the lazy-build
//     contract the dispatcher's spec requires.
//
// Full message logic (persistence, validation, blocks, unread,
// etc.) is out of scope for Phase 1.
package devicemessage

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service is the example MessageService. Single dependency: the
// EventDispatcher. No direct Redis / Socket.IO imports — that's
// the centralization rule made structural.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService constructs the example service.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// SendMessageInput is the demonstrated input shape for fanning a
// new message out to receiver devices. PerDeviceCiphertext maps
// each receiver deviceID to the message's ciphertext encrypted for
// that device (the encryption layer is out of scope here — the
// caller supplies the per-device ciphertexts).
type SendMessageInput struct {
	ChatID              string
	MessageID           string
	SenderUserID        string
	SenderDeviceID      string
	// TargetUserID is the user whose devices appear in
	// PerDeviceCiphertext (receiver fanout: receiverUserID;
	// self-sync to sender's other devices: senderUserID). Required
	// for Phase 2 persistence — the device_events row carries it as
	// user_id. This example assumes single-user per call; a real
	// integration with dual-user fanout (like the production
	// delete-for-everyone) would build a per-device userID map in
	// the loop.
	TargetUserID        string
	PerDeviceCiphertext map[string]string // deviceID -> ciphertext
	ReplyToMessageID    string
	IsForward           bool
	SentAt              int64
}

// SendMessage fans a new message out to every receiving device.
// Each device gets its own ciphertext.
//
// Goes ENTIRELY through the dispatcher. No direct Redis, no direct
// Socket.IO.
func (s *Service) SendMessage(ctx context.Context, in SendMessageInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		// Capture loop vars in closure.
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.MessageNewPayload{
				ChatID:           in.ChatID,
				MessageID:        in.MessageID,
				SenderUserID:     in.SenderUserID,
				SenderDeviceID:   in.SenderDeviceID,
				Ciphertext:       ct,
				ReplyToMessageID: in.ReplyToMessageID,
				IsForward:        in.IsForward,
				SentAt:           in.SentAt,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeMessageNew, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}

// EditMessageInput — SendMessageInput + edit timestamp.
type EditMessageInput struct {
	ChatID              string
	MessageID           string
	SenderUserID        string
	SenderDeviceID      string
	TargetUserID        string
	PerDeviceCiphertext map[string]string
	EditedAt            int64
}

// EditMessage fans an edit out to every receiving device.
func (s *Service) EditMessage(ctx context.Context, in EditMessageInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.MessageEditPayload{
				ChatID:         in.ChatID,
				MessageID:      in.MessageID,
				SenderUserID:   in.SenderUserID,
				SenderDeviceID: in.SenderDeviceID,
				Ciphertext:     ct,
				EditedAt:       in.EditedAt,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeMessageEdit, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}

// DeleteMessageInput — SendMessageInput + delete timestamp.
type DeleteMessageInput struct {
	ChatID              string
	MessageID           string
	SenderUserID        string
	SenderDeviceID      string
	TargetUserID        string
	PerDeviceCiphertext map[string]string
	DeletedAt           int64
}

// DeleteMessage fans a delete-tombstone out to every receiving
// device. Ciphertext per device carries the tombstone payload.
func (s *Service) DeleteMessage(ctx context.Context, in DeleteMessageInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.MessageDeletePayload{
				ChatID:         in.ChatID,
				MessageID:      in.MessageID,
				SenderUserID:   in.SenderUserID,
				SenderDeviceID: in.SenderDeviceID,
				Ciphertext:     ct,
				DeletedAt:      in.DeletedAt,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeMessageDelete, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}
