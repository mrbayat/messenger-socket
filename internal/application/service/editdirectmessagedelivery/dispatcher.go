// Package editdirectmessagedelivery owns the RECEIVER-side fanout of
// EDIT_DIRECT_MESSAGE: the DIRECT_MESSAGE_EDITED payload, its wire
// transformer (wire.go — public event EDIT_DIRECT_MESSAGE), and the
// emit to every receiver device, each with its own end-to-end-encrypted
// ciphertext.
//
// Structural twin of directmessagedelivery. The differences vs the
// SEND delivery package:
//
//   - Different substrate event type
//     (deviceevent.EventTypeDirectMessageEdited vs
//     EventTypeDirectMessageDelivered).
//   - Different internal payload type
//     (deviceevent.DirectMessageEditedPayload — minimal: no
//     messageType, no replyToMessageId, no isForward, no
//     timestamp).
//   - Different wire event name (EDIT_DIRECT_MESSAGE vs
//     DIRECT_MESSAGE_DELIVERED).
//
// PERSISTENCE + SEQ are NOT done here. The editdirectmessagepersist
// orchestrator collects Targets from this package and from
// editdirectmessagesendersync, persists all of them in ONE
// DeviceEventStore AppendBatch call, stamps each Target with the
// store-assigned seq, and only then calls EmitAssigned; replay
// re-reads the same rows via LoadBatch.
//
// ENVELOPE FILTERING: Targets iterates the FULL in.Envelopes slice and
// SKIPS IsSenderCompanion == true entries — those belong to the sibling
// editdirectmessagesendersync package (EDIT_DIRECT_MESSAGE_SYNC to the
// sender's own devices).
package editdirectmessagedelivery

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one receiver device of an edit with its internal payload.
// Seq is the store-assigned device_seq; zero until the orchestrator
// stamps it after AppendBatch.
type Target struct {
	DeviceID string
	Seq      int64
	Payload  deviceevent.DirectMessageEditedPayload
}

// Targets returns one Target per receiver device in in.Envelopes
// (IsSenderCompanion == false, non-blank deviceId and ciphertext), in
// envelope order. A repeated deviceId keeps its first envelope so each
// device maps to exactly one persisted row. Only Ciphertext varies
// between Targets.
func Targets(in directmessage.EditDeliveryDispatchInput) []Target {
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
			Payload: deviceevent.DirectMessageEditedPayload{
				MessageID:      in.MessageID,
				ChatID:         in.ChatID,
				ReceiverUserID: in.ReceiverUserID,
				SenderUserID:   in.SenderUserID,
				SenderDeviceID: in.SenderDeviceID,
				Ciphertext:     env.Ciphertext,
			},
		})
	}
	return targets
}

// Service emits already-persisted DIRECT_MESSAGE_EDITED events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's edit to its device as
// EDIT_DIRECT_MESSAGE with the Target's store-assigned seq as
// deviceEventSeq. Best-effort: per-device failures are logged inside
// the substrate.
func (s *Service) EmitAssigned(ctx context.Context, receiverUserID string, targets []Target) {
	assigned := make([]eventdispatcher.AssignedTarget, 0, len(targets))
	for _, t := range targets {
		assigned = append(assigned, eventdispatcher.AssignedTarget{DeviceID: t.DeviceID, Seq: t.Seq, Payload: t.Payload})
	}
	s.dispatcher.EmitAssignedTargets(ctx, receiverUserID, deviceevent.EventTypeDirectMessageEdited, assigned, toEditDirectMessageReceiverWirePayload)
}
