// Package directmessagedeleteforeveryonesync owns the dual-user
// fanout of DIRECT_MESSAGE_DELETE_FOR_EVERYONE_SYNC: the
// DIRECT_MESSAGE_DELETED_FOR_EVERYONE tombstone payload, its wire
// transformer (wire.go), and the emit to BOTH the receiver's devices
// AND the sender's companion devices. The originating device (the
// sender's authenticated device) is excluded.
//
// PERSISTENCE + SEQ are NOT done here. The
// directmessagedeleteforeveryonepersist orchestrator collects Targets
// from this package, persists all of them in ONE DeviceEventStore
// AppendBatch call, stamps each Target with the store-assigned seq,
// and only then calls EmitAssigned; replay re-reads the same rows via
// LoadBatch.
//
// ONE event type and ONE wire shape for both directions: every Target
// is a deviceevent.EventTypeDirectMessageDeletedForEveryone row with a
// deviceevent.DirectMessageDeletedForEveryonePayload, emitted through
// toDirectMessageDeletedForEveryoneWirePayload. The IsSenderCompanion
// routing flag is server-side-only (originating-device exclusion +
// owning user) and never reaches the wire.
//
// Filtering rules (Targets):
//
//   - Companion-gated originating-device exclusion: the originating
//     device is ALWAYS the sender's own authenticated device, so the
//     check is GATED by IsSenderCompanion == true — a receiver device
//     that happens to share a deviceID string with the sender's auth
//     device (deviceIDs are per-user, not globally unique) is NOT
//     dropped.
//
//   - Defensive blank-field skip: empty deviceId/ciphertext entries
//     are dropped.
//
//   - Owning-user defensive check: an IsSenderCompanion entry with
//     empty SenderUserID, or a receiver entry with empty ReceiverID,
//     signals a malformed input from upstream — skip.
package directmessagedeleteforeveryonesync

import (
	"context"
	"sync"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

// Target is one device of a delete-for-everyone with its owning user
// (the receiver for receiver entries, the sender for companion
// entries) and its internal payload. Seq is the store-assigned
// device_seq; zero until the orchestrator stamps it after AppendBatch.
type Target struct {
	DeviceID string
	UserID   string
	Seq      int64
	Payload  deviceevent.DirectMessageDeletedForEveryonePayload
}

// Targets returns one Target per accepted entry of in.Messages, in
// message order (see the package doc for the filtering rules). A
// repeated (owning user, deviceId) pair keeps its first entry so each
// device maps to exactly one persisted row; a receiver and a companion
// device sharing a deviceId string are different devices and both
// kept. Only Ciphertext varies between payloads.
func Targets(in directmessage.DeleteForEveryoneSyncDispatchInput) []Target {
	targets := make([]Target, 0, len(in.Messages))
	seen := make(map[[2]string]struct{}, len(in.Messages))
	for _, msg := range in.Messages {
		if msg.IsSenderCompanion && in.OriginatingDeviceID != "" && msg.DeviceID == in.OriginatingDeviceID {
			continue
		}
		if msg.DeviceID == "" || msg.Ciphertext == "" {
			continue
		}
		userID := in.ReceiverID
		if msg.IsSenderCompanion {
			userID = in.SenderUserID
		}
		if userID == "" {
			continue
		}
		key := [2]string{userID, msg.DeviceID}
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		targets = append(targets, Target{
			DeviceID: msg.DeviceID,
			UserID:   userID,
			Payload: deviceevent.DirectMessageDeletedForEveryonePayload{
				ChatID:         in.ChatID,
				SenderID:       in.SenderUserID,
				SenderDeviceID: in.OriginatingDeviceID,
				Ciphertext:     msg.Ciphertext,
			},
		})
	}
	return targets
}

// Service emits already-persisted DIRECT_MESSAGE_DELETED_FOR_EVERYONE
// events.
type Service struct {
	dispatcher *eventdispatcher.Service
}

// NewService wires the emitter.
func NewService(dispatcher *eventdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// EmitAssigned routes each Target's tombstone to its device, routed as
// the Target's owning user, with the Target's store-assigned seq as
// deviceEventSeq. Best-effort: per-device failures are logged inside
// the substrate. Returns once every emit attempt has finished.
func (s *Service) EmitAssigned(ctx context.Context, targets []Target) {
	batches := uniqueDeviceBatches(targets)
	if len(batches) == 1 {
		s.emitBatch(ctx, batches[0])
		return
	}
	var wg sync.WaitGroup
	for _, batch := range batches {
		wg.Add(1)
		go func(batch []Target) {
			defer wg.Done()
			s.emitBatch(ctx, batch)
		}(batch)
	}
	wg.Wait()
}

// emitBatch emits targets whose deviceIDs are unique within the batch,
// as eventdispatcher.EmitAssigned keys seqs, builders and owning users
// by deviceID.
func (s *Service) emitBatch(ctx context.Context, targets []Target) {
	deviceIDs := make([]string, 0, len(targets))
	seqs := make(map[string]int64, len(targets))
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(targets))
	deviceUserIDs := make(map[string]string, len(targets))
	for _, t := range targets {
		payload := t.Payload
		deviceIDs = append(deviceIDs, t.DeviceID)
		seqs[t.DeviceID] = t.Seq
		builders[t.DeviceID] = func() any { return payload }
		deviceUserIDs[t.DeviceID] = t.UserID
	}

	s.dispatcher.EmitAssigned(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageDeletedForEveryone,
		seqs,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageDeletedForEveryoneWirePayload,
			DeviceUserIDs: deviceUserIDs,
		},
	)
}

// uniqueDeviceBatches splits targets into the fewest in-order batches
// in which no deviceID repeats. Normally that is one batch; a second
// one appears only when a receiver and a companion device share a
// deviceId string.
func uniqueDeviceBatches(targets []Target) [][]Target {
	if len(targets) == 0 {
		return nil
	}
	var batches [][]Target
	var seen []map[string]struct{}
	for _, t := range targets {
		i := 0
		for ; i < len(batches); i++ {
			if _, dup := seen[i][t.DeviceID]; !dup {
				break
			}
		}
		if i == len(batches) {
			batches = append(batches, nil)
			seen = append(seen, map[string]struct{}{})
		}
		batches[i] = append(batches[i], t)
		seen[i][t.DeviceID] = struct{}{}
	}
	return batches
}
