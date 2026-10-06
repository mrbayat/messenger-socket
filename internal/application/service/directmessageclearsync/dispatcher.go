// Package directmessageclearsync owns the companion fanout of
// DIRECT_MESSAGE_CLEAR_SYNC: the DIRECT_MESSAGE_CLEARED payload, its
// wire transformer (wire.go), and the emit to the originating user's
// COMPANION devices — every device the same user has connected EXCEPT
// the one that submitted the request. The chat partner is never a
// target, and no chatId exists at any layer (the chat is encoded
// inside each ciphertext).
//
// Two names on purpose: the store / substrate event_type is
// DIRECT_MESSAGE_CLEARED (deviceevent.EventTypeDirectMessageCleared);
// the wire `event` the client routes on is DIRECT_MESSAGE_CLEAR_SYNC
// (WireEventDirectMessageClearSync, set by the transformer).
//
// PERSISTENCE + SEQ are NOT done here. The directmessageclearpersist
// orchestrator collects Targets from this package, persists all of
// them in ONE DeviceEventStore AppendBatch call, stamps each Target
// with the store-assigned seq, and only then calls EmitAssigned;
// replay re-reads the same rows via LoadBatch.
//
// Filtering rules (Targets):
//
//   - Originating-device exclusion: the submitting device already
//     applied the clear locally.
//
//   - Defensive blank-field skip: empty deviceId/ciphertext entries
//     are dropped (validation upstream should catch these).
package directmessageclearsync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one companion device of a clear with its internal payload.
// Seq is the store-assigned device_seq; zero until the orchestrator
// stamps it after AppendBatch.
type Target struct {
	DeviceID string
	Seq      int64
	Payload  deviceevent.DirectMessageClearedPayload
}

// Targets returns one Target per accepted entry of in.Ciphertexts, in
// input order (see the package doc for the filtering rules). A
// repeated deviceId keeps its first entry so each device maps to
// exactly one persisted row. Every payload carries the same clearedAt
// (UnixMilli) so all devices share one view of when the clear
// happened; only Ciphertext varies. An empty in.UserID yields no
// Targets: every row needs an owning user.
func Targets(in directmessage.ClearSyncDispatchInput, clearedAt int64) []Target {
	if in.UserID == "" {
		return nil
	}
	targets := make([]Target, 0, len(in.Ciphertexts))
	seen := make(map[string]struct{}, len(in.Ciphertexts))
	for _, item := range in.Ciphertexts {
		if in.OriginatingDeviceID != "" && item.DeviceID == in.OriginatingDeviceID {
			continue
		}
		if item.DeviceID == "" || item.Ciphertext == "" {
			continue
		}
		if _, dup := seen[item.DeviceID]; dup {
			continue
		}
		seen[item.DeviceID] = struct{}{}
		targets = append(targets, Target{
			DeviceID: item.DeviceID,
			Payload: deviceevent.DirectMessageClearedPayload{
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     item.Ciphertext,
				ClearedAt:      clearedAt,
			},
		})
	}
	return targets
}

// Service emits already-persisted DIRECT_MESSAGE_CLEARED events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's payload to its device with the
// Target's store-assigned seq as deviceEventSeq. Best-effort: per-device
// failures are logged inside the substrate.
func (s *Service) EmitAssigned(ctx context.Context, userID string, targets []Target) {
	assigned := make([]eventdispatcher.AssignedTarget, 0, len(targets))
	for _, t := range targets {
		assigned = append(assigned, eventdispatcher.AssignedTarget{DeviceID: t.DeviceID, Seq: t.Seq, Payload: t.Payload})
	}
	s.dispatcher.EmitAssignedTargets(ctx, userID, deviceevent.EventTypeDirectMessageCleared, assigned, toDirectMessageClearSyncWirePayload)
}
