// Package devicechat is an EXAMPLE integration showing chat-
// lifecycle events fanning out via the Phase 1 device-event
// dispatch substrate. Same shape as devicemessage — single
// dependency on the EventDispatcher, per-device payload builders,
// no direct Redis / Socket.IO imports.
//
// Not a full chat-business implementation. Full chat lifecycle
// (membership rules, ownership, archival, etc.) is out of scope
// for Phase 1.
package devicechat

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Service is the example ChatService. Single dependency: the
// EventDispatcher.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService constructs the example service.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// CreateChatInput demonstrates the chat-create fanout shape. The
// PerDeviceCiphertext map carries the chat metadata (name, members,
// etc.) encrypted for each receiving device — including the
// creator's own other devices for sync.
type CreateChatInput struct {
	ChatID              string
	ChatType            deviceevent.ChatType
	ActorUserID         string
	ActorDeviceID       string
	// TargetUserID is the user whose devices appear in
	// PerDeviceCiphertext (required for Phase 2 persistence — the
	// device_events row carries it as user_id).
	TargetUserID        string
	PerDeviceCiphertext map[string]string
	Timestamp           int64
}

// CreateChat fans a chat-created event out to every recipient
// device.
func (s *Service) CreateChat(ctx context.Context, in CreateChatInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.ChatCreatedPayload{
				ChatID:          in.ChatID,
				ChatType:        in.ChatType,
				CreatorUserID:   in.ActorUserID,
				CreatorDeviceID: in.ActorDeviceID,
				Ciphertext:      ct,
				CreatedAt:       in.Timestamp,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeChatCreated, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}

// UpdateChatInput demonstrates the chat-update fanout shape.
type UpdateChatInput struct {
	ChatID              string
	ActorUserID         string
	ActorDeviceID       string
	// TargetUserID is the user whose devices appear in
	// PerDeviceCiphertext (required for Phase 2 persistence — the
	// device_events row carries it as user_id).
	TargetUserID        string
	PerDeviceCiphertext map[string]string
	Timestamp           int64
}

// UpdateChat fans a chat-updated event out to every recipient
// device.
func (s *Service) UpdateChat(ctx context.Context, in UpdateChatInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.ChatUpdatedPayload{
				ChatID:          in.ChatID,
				UpdaterUserID:   in.ActorUserID,
				UpdaterDeviceID: in.ActorDeviceID,
				Ciphertext:      ct,
				UpdatedAt:       in.Timestamp,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeChatUpdated, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}

// DeleteChatInput demonstrates the chat-delete fanout shape.
type DeleteChatInput struct {
	ChatID              string
	ActorUserID         string
	ActorDeviceID       string
	// TargetUserID is the user whose devices appear in
	// PerDeviceCiphertext (required for Phase 2 persistence — the
	// device_events row carries it as user_id).
	TargetUserID        string
	PerDeviceCiphertext map[string]string
	Timestamp           int64
}

// DeleteChat fans a chat-deleted event out to every recipient
// device.
func (s *Service) DeleteChat(ctx context.Context, in DeleteChatInput) error {
	deviceIDs := make([]string, 0, len(in.PerDeviceCiphertext))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(in.PerDeviceCiphertext))
	for deviceID, ciphertext := range in.PerDeviceCiphertext {
		deviceIDs = append(deviceIDs, deviceID)
		dID := deviceID
		ct := ciphertext
		builders[dID] = func() any {
			return deviceevent.ChatDeletedPayload{
				ChatID:          in.ChatID,
				DeleterUserID:   in.ActorUserID,
				DeleterDeviceID: in.ActorDeviceID,
				Ciphertext:      ct,
				DeletedAt:       in.Timestamp,
			}
		}
	}
	return s.dispatcher.DispatchToDevices(ctx, deviceIDs, deviceevent.EventTypeChatDeleted, builders, &eventdispatcher.DispatchOptions{
		DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.TargetUserID),
	})
}
