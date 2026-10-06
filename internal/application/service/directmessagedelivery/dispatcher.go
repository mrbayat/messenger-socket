// Package directmessagedelivery owns the RECEIVER-side fanout of
// DIRECT_MESSAGE_SEND: the DIRECT_MESSAGE_DELIVERED payload, its wire
// transformer (wire.go), and the emit to every receiver device, each
// with its own end-to-end-encrypted ciphertext.
//
// PERSISTENCE + SEQ are NOT done here. The directmessagesendpersist
// orchestrator collects Targets from this package and from
// directmessagesendersync, persists all of them in ONE DeviceEventStore
// AppendBatch call, stamps each Target with the store-assigned seq, and
// only then calls EmitAssigned; replay re-reads the same rows via
// LoadBatch.
//
// ENVELOPE FILTERING: Targets iterates the FULL in.Envelopes slice and
// SKIPS IsSenderCompanion == true entries — those belong to the sibling
// directmessagesendersync package (DIRECT_MESSAGE_SYNC to the sender's
// own devices).
package directmessagedelivery

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one receiver device of a send with its internal payload.
// Seq is the store-assigned device_seq; zero until the orchestrator
// stamps it after AppendBatch.
type Target struct {
	DeviceID string
	Seq      int64
	Payload  deviceevent.DirectMessageDeliveredPayload
}

// Targets returns one Target per receiver device in in.Envelopes
// (IsSenderCompanion == false, non-blank deviceId and ciphertext), in
// envelope order. A repeated deviceId keeps its first envelope so each
// device maps to exactly one persisted row and one idempotency key.
// Only Ciphertext varies between Targets.
func Targets(in directmessage.DeliveryDispatchInput) []Target {
	targets := make([]Target, 0, len(in.Envelopes))
	seen := make(map[string]struct{}, len(in.Envelopes))
	for _, env := range in.Envelopes {
		if env.IsSenderCompanion {
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			continue
		}
		if _, dup := seen[env.DeviceID]; dup {
			continue
		}
		seen[env.DeviceID] = struct{}{}
		targets = append(targets, Target{
			DeviceID: env.DeviceID,
			Payload: deviceevent.DirectMessageDeliveredPayload{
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
				Ciphertext:       env.Ciphertext,
			},
		})
	}
	return targets
}

// Service emits already-persisted DIRECT_MESSAGE_DELIVERED events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's DIRECT_MESSAGE_DELIVERED to its
// device with the Target's store-assigned seq as deviceEventSeq.
// Best-effort: per-device failures are logged inside the substrate.
func (s *Service) EmitAssigned(ctx context.Context, receiverUserID string, targets []Target) {
	assigned := make([]eventdispatcher.AssignedTarget, 0, len(targets))
	for _, t := range targets {
		assigned = append(assigned, eventdispatcher.AssignedTarget{DeviceID: t.DeviceID, Seq: t.Seq, Payload: t.Payload})
	}
	s.dispatcher.EmitAssignedTargets(ctx, receiverUserID, deviceevent.EventTypeDirectMessageDelivered, assigned, toDirectMessageDeliveredWirePayload)
}
