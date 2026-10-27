// Package chatlockstatesync owns the companion fanout of
// chat:lock:state: the ChatLockStateSyncedPayload, its wire
// transformer (wire.go), and the emit to the originating user's
// COMPANION devices — every device the same user has connected
// EXCEPT the one that submitted the request.
//
// Structural twin of chatfoldersync. Store / substrate event_type
// and the public wire fanout event are chat:lock:state:sync
// (deviceevent.EventTypeChatLockStateSynced /
// WireEventChatLockStateSync). Inbound remains chat:lock:state;
// the originating socket receives chat:lock:state:ack.
//
// PERSISTENCE + SEQ are NOT done here. The
// chatlockstatesyncpersist orchestrator collects Targets, persists
// them in ONE DeviceEventStore AppendBatch call, stamps each
// Target with the store-assigned seq, and only then calls
// EmitAssigned; replay re-reads the same rows via LoadBatch.
//
// Filtering rules (Targets):
//
//   - Originating-device exclusion: the submitting device already
//     applied the lock-state sync locally.
//
//   - Defensive blank-field skip: empty deviceId/ciphertext entries
//     are dropped (validation upstream should catch these).
package chatlockstatesync

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/chatlockstate"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one companion device of a lock-state sync with its
// internal payload. Seq is the store-assigned device_seq; zero
// until the orchestrator stamps it after AppendBatch.
type Target struct {
	DeviceID string
	Seq      int64
	Payload  deviceevent.ChatLockStateSyncedPayload
}

// Targets returns one Target per accepted entry of in.Ciphertexts,
// in input order (see the package doc for the filtering rules). A
// repeated deviceId keeps its first entry so each device maps to
// exactly one persisted row. Every payload carries the same
// syncedAt (UnixMilli); only Ciphertext varies. An empty
// in.UserID yields no Targets: every row needs an owning user.
func Targets(in chatlockstate.ChatLockStateDispatchInput, syncedAt int64) []Target {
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
			Payload: deviceevent.ChatLockStateSyncedPayload{
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     item.Ciphertext,
				SyncedAt:       syncedAt,
			},
		})
	}
	return targets
}

// Service emits already-persisted chat:lock:state:sync events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's payload to its device with the
// Target's store-assigned seq as deviceEventSeq. Best-effort: per-
// device failures are logged inside the substrate.
func (s *Service) EmitAssigned(ctx context.Context, userID string, targets []Target) {
	assigned := make([]eventdispatcher.AssignedTarget, 0, len(targets))
	for _, t := range targets {
		assigned = append(assigned, eventdispatcher.AssignedTarget{DeviceID: t.DeviceID, Seq: t.Seq, Payload: t.Payload})
	}
	s.dispatcher.EmitAssignedTargets(ctx, userID, deviceevent.EventTypeChatLockStateSynced, assigned, toChatLockStateSyncWirePayload)
}
