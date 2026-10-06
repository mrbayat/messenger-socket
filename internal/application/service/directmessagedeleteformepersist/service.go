// Package directmessagedeleteformepersist persists every per-device
// tombstone of one DIRECT_MESSAGE_DELETE_FOR_ME_SYNC in a single
// DeviceEventStore AppendBatch call and then emits them with the
// store-assigned seqs.
//
// The handler calls the two steps around its ack:
//
//	Persist (one AppendBatch) → ack to the originating socket → Emit
//
// so a successful ack always means the tombstones are durable, and
// every emitted deviceEventSeq is the seq the store holds for replay
// via LoadBatch.
//
// Persisted rows: one DIRECT_MESSAGE_DELETED_FOR_ME per companion
// device of the requesting user (the originating device excluded),
// all with user_id = that user. Payload is the JSON of the INTERNAL
// deviceevent.DirectMessageDeletedForMePayload — the same bytes the
// replay decoder in directmessagedeleteformesync/wire.go unmarshals.
//
// NO idempotency_key is sent: a repeated request (including a client
// retry after an error) intentionally appends fresh rows with fresh
// seqs.
package directmessagedeleteformepersist

import (
	"context"
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/directmessagedeleteformesync"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Persisted holds the targets of a persisted delete-for-me, each
// stamped with its store-assigned seq. The zero value emits nothing.
type Persisted struct {
	userID  string
	targets []directmessagedeleteformesync.Target
}

// Service orchestrates the persist + emit pair.
type Service struct {
	store port.DeviceEventStoreClient
	sync  *directmessagedeleteformesync.Service
}

// NewService wires the orchestrator.
func NewService(
	store port.DeviceEventStoreClient,
	sync *directmessagedeleteformesync.Service,
) *Service {
	return &Service{store: store, sync: sync}
}

// Persist appends every target row in ONE AppendBatch call and returns
// them stamped with their seqs. No targets → no RPC and an empty
// Persisted. Any error (RPC, or a response that does not match the
// request one-to-one) means nothing may be acked or emitted.
func (s *Service) Persist(ctx context.Context, in directmessage.DeleteForMeSyncDispatchInput) (Persisted, error) {
	targets := directmessagedeleteformesync.Targets(in)
	if len(targets) == 0 {
		return Persisted{}, nil
	}

	entries := make([]deviceeventstore.AppendEntry, 0, len(targets))
	for _, t := range targets {
		b, err := json.Marshal(t.Payload)
		if err != nil {
			return Persisted{}, fmt.Errorf("direct-message-delete-for-me-persist: marshal payload: %w", err)
		}
		entries = append(entries, deviceeventstore.AppendEntry{
			DeviceID:  t.DeviceID,
			UserID:    in.UserID,
			EventType: string(deviceevent.EventTypeDirectMessageDeletedForMe),
			Payload:   b,
		})
	}

	events, err := deviceeventappend.Correlate(ctx, s.store, entries)
	if err != nil {
		return Persisted{}, fmt.Errorf("direct-message-delete-for-me-persist: %w", err)
	}

	for i := range targets {
		targets[i].Seq = events[i].DeviceSeq
	}
	return Persisted{userID: in.UserID, targets: targets}, nil
}

// Emit sends every persisted tombstone and returns once all emits
// finished. Best-effort: the events are already durable, so a failed
// emit is recovered by replay.
func (s *Service) Emit(ctx context.Context, p Persisted) {
	s.sync.EmitAssigned(ctx, p.userID, p.targets)
}
