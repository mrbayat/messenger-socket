// Package editdirectmessagesendersync owns the SENDER-COMPANION fanout
// of EDIT_DIRECT_MESSAGE: the EDIT_DIRECT_MESSAGE_SYNC payload, its
// wire transformer (wire.go), and the emit to the sender's OTHER
// devices — every companion device except the one that originated the
// edit — so an edit from one device shows up on the user's other
// devices.
//
// Structural twin of directmessagesendersync, with
// deviceevent.DirectMessageEditedPayload as the internal payload (the
// same struct the receiver side persists) and
// deviceevent.EventTypeDirectMessageEditSync as the substrate type.
//
// PERSISTENCE + SEQ are NOT done here. The editdirectmessagepersist
// orchestrator collects Targets from this package and from
// editdirectmessagedelivery, persists all of them in ONE
// DeviceEventStore AppendBatch call, stamps each Target with the
// store-assigned seq, and only then calls EmitAssigned; replay
// re-reads the same rows via LoadBatch.
//
// Block-check asymmetry: the companion rows exist REGARDLESS of the
// block-check outcome (the receiver may have blocked the sender, but
// the sender's own other devices still need to know the sender edited
// their message). Only the receiver rows are skipped on block.
//
// ENVELOPE FILTERING: Targets iterates the FULL in.Envelopes slice and
// keeps only IsSenderCompanion == true entries; the sibling
// editdirectmessagedelivery package handles the receiver entries.
//
// ORIGINATING-DEVICE EXCLUSION: the device that submitted the
// EDIT_DIRECT_MESSAGE gets the ack instead, so it is neither persisted
// nor emitted here.
package editdirectmessagesendersync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one sender-companion device of an edit with its internal
// payload. Seq is the store-assigned device_seq; zero until the
// orchestrator stamps it after AppendBatch.
type Target struct {
	DeviceID string
	Seq      int64
	Payload  deviceevent.DirectMessageEditedPayload
}

// Targets returns one Target per sender-companion device in
// in.Envelopes (IsSenderCompanion == true, non-blank deviceId and
// ciphertext, not the originating device), in envelope order. A
// repeated deviceId keeps its first envelope so each device maps to
// exactly one persisted row. SenderDeviceID is the originating device.
func Targets(in directmessage.EditSenderDeviceSyncInput) []Target {
	targets := make([]Target, 0, len(in.Envelopes))
	seen := make(map[string]struct{}, len(in.Envelopes))
	for _, env := range in.Envelopes {
		if !env.IsSenderCompanion {
			continue
		}
		if env.DeviceID == "" || env.Ciphertext == "" {
			continue
		}
		if in.OriginatingDeviceID != "" && env.DeviceID == in.OriginatingDeviceID {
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
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     env.Ciphertext,
			},
		})
	}
	return targets
}

// Service emits already-persisted EDIT_DIRECT_MESSAGE_SYNC events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's EDIT_DIRECT_MESSAGE_SYNC to its
// device with the Target's store-assigned seq as deviceEventSeq.
// Best-effort: per-device failures are logged inside the substrate.
func (s *Service) EmitAssigned(ctx context.Context, senderUserID string, targets []Target) {
	assigned := make([]eventdispatcher.AssignedTarget, 0, len(targets))
	for _, t := range targets {
		assigned = append(assigned, eventdispatcher.AssignedTarget{DeviceID: t.DeviceID, Seq: t.Seq, Payload: t.Payload})
	}
	s.dispatcher.EmitAssignedTargets(ctx, senderUserID, deviceevent.EventTypeDirectMessageEditSync, assigned, toEditDirectMessageCompanionWirePayload)
}
