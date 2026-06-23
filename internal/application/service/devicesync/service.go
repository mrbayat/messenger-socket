// Package devicesync is the orchestration layer for Phase 3 sync:
// IDENTIFY-side sync detection + replay-batch emission, client-
// driven pagination via DEVICE_SYNC_NEXT, and sync-complete buffer
// flush.
//
// The three public methods correspond to the three sync-lifecycle
// hooks:
//
//   - OnIdentify     — at IDENTIFY: detect sync requirement, flip
//     state to SYNCING (synchronously, BEFORE any
//     await), emit the first batch.
//   - EmitNextBatch  — at DEVICE_SYNC_NEXT: load + emit the next
//     batch; trigger completion on hasMore=false.
//   - completeSync   — internal: flush buffer + transition to
//     StateNormal.
//
// CRITICAL ATOMICITY at OnIdentify: the synchronous state flip to
// StateSyncing happens BEFORE the goroutine awaits the first
// batch's Cassandra fetch. From the moment of the flip, any
// concurrent dispatch through the substrate finds this device in
// StateSyncing and buffers instead of emitting. The "before any
// await" rule is what makes that race-safe.
package devicesync

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/devicereplay"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/application/service/devicesyncsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/pkg/logger"
)

// DeviceEventBatchData is the public wire shape of the
// DEVICE_EVENT_BATCH `data` field. Carries the page of replayed
// events + pagination metadata.
//
// Events are the per-event transformer outputs (each is itself a
// project-standard {event, status, data} envelope) — client UI
// code processes them the same way it processes realtime emits.
type DeviceEventBatchData struct {
	Events  []any `json:"events"`
	NextSeq int64 `json:"nextSeq"`
	HasMore bool  `json:"hasMore"`
}

// Service orchestrates the sync lifecycle. Stateless beyond its
// injected dependencies; safe for concurrent use across sockets
// (the Manager + EventDispatcher carry the per-device serializing
// state).
type Service struct {
	sessions *devicesyncsession.Manager
	replay   *devicereplay.Service
	seq      *devicesequence.Service
	emit     port.Emitter
}

// NewService wires the sync service.
func NewService(
	sessions *devicesyncsession.Manager,
	replay *devicereplay.Service,
	seq *devicesequence.Service,
	emit port.Emitter,
) *Service {
	return &Service{
		sessions: sessions,
		replay:   replay,
		seq:      seq,
		emit:     emit,
	}
}

// OnIdentify is the sync hook called from the IDENTIFY handler
// AFTER auth, room-join, and IDENTIFY_ACK emit.
//
// Decision tree:
//
//   - currentDeviceSeq ≤ lastDeviceEventSeq → no replay required.
//     The Manager record (Initialize'd at IDENTIFY) stays at
//     StateNormal; realtime dispatch flows straight to the wire.
//
//   - currentDeviceSeq > lastDeviceEventSeq → replay required.
//     Flip state to StateSyncing SYNCHRONOUSLY (before any
//     await); subsequent concurrent dispatches buffer instead of
//     emit. Then load + emit the first batch.
//
// Fire-and-forget at the API level: returns nil even on replay
// load failure (the failure path emits INTERNAL_SERVER_ERROR to
// the originating socket and keeps the device in StateSyncing —
// the client retries via reconnect).
func (s *Service) OnIdentify(ctx context.Context, socketID, deviceID string, lastDeviceEventSeq int64) error {
	fmt.Println(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>> 111", lastDeviceEventSeq)
	currentSeq, err := s.seq.GetCurrentSeq(ctx, deviceID)
	fmt.Println(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>> 222", currentSeq)
	if err != nil {
		logger.Error("devicesync: read current seq failed",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		// Fail-open: treat as no-replay-needed; realtime proceeds.
		// A transient Redis blip should not block IDENTIFY.
		return nil
	}

	if currentSeq <= lastDeviceEventSeq {
		fmt.Println(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>> 333")
		logger.Info("devicesync: no replay required",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"lastDeviceEventSeq", lastDeviceEventSeq,
			"currentSeq", currentSeq,
		)
		return nil
	}

	// SYNCHRONOUS state flip — no await between this and the next
	// statement. From the moment SetState returns, the dispatcher's
	// per-device check sees StateSyncing and buffers. The
	// lastSyncedSeq write happens before the first batch loads so
	// the drain filter (strict >) is correct from the very first
	// buffered event.
	s.sessions.SetState(deviceID, devicesync.StateSyncing)
	s.sessions.SetLastSyncedSeq(deviceID, lastDeviceEventSeq)

	logger.Info("devicesync: entering SYNCING",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"lastDeviceEventSeq", lastDeviceEventSeq,
		"currentSeq", currentSeq,
	)
	fmt.Println(">>>>>>>>>>>>>>>>>>>>>>>>>>>>>> 444")
	// Load + emit the first batch. Subsequent batches are
	// pull-driven by the client (DEVICE_SYNC_NEXT).
	s.EmitNextBatch(ctx, socketID, deviceID, lastDeviceEventSeq)
	return nil
}

// EmitNextBatch loads the next page from Cassandra, emits it via
// the originating socket, updates the per-device cursor, and (on
// hasMore=false) triggers sync completion + buffer flush.
//
// Called from:
//   - OnIdentify (for the first batch).
//   - DEVICE_SYNC_NEXT handler (for every subsequent batch).
//
// Errors are isolated inside this method — the caller's
// fire-and-forget contract is preserved. On error: emit
// INTERNAL_SERVER_ERROR to the originating socket; DO NOT
// transition the device to StateNormal (the client must retry
// via reconnect; transitioning would flush the buffer and resume
// realtime even though replayed events are still missing).
func (s *Service) EmitNextBatch(ctx context.Context, socketID, deviceID string, afterSeq int64) {
	batch, err := s.replay.LoadBatch(ctx, deviceID, afterSeq)
	if err != nil {
		logger.Error("devicesync: load batch failed; staying in SYNCING",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"afterSeq", afterSeq,
			"error", err.Error(),
		)
		// Per-spec: stay in SYNCING. The client surfaces the
		// INTERNAL_SERVER_ERROR and the SDK reconnects.
		_ = s.emit.EmitToSocket(ctx, socketID, response.SuccessEmpty(event.InternalServerError))
		return
	}

	fmt.Println("devicesync data >>>>>>>>>>>>>>>>>>>>>", batch.Events, batch.NextSeq)
	wirePayload := response.Success(event.DeviceEventBatch, DeviceEventBatchData{
		Events:  batch.Events,
		NextSeq: batch.NextSeq,
		HasMore: batch.HasMore,
	})

	if err := s.emit.EmitToSocket(ctx, socketID, wirePayload); err != nil {
		logger.Error("devicesync: emit batch failed",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"afterSeq", afterSeq,
			"nextSeq", batch.NextSeq,
			"hasMore", batch.HasMore,
			"error", err.Error(),
		)
		// Emit-failure is best-effort; persistence on Cassandra
		// is intact; the client retries via reconnect.
		return
	}

	s.sessions.SetLastSyncedSeq(deviceID, batch.NextSeq)

	logger.Debug("devicesync: batch emitted",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"afterSeq", afterSeq,
		"nextSeq", batch.NextSeq,
		"count", len(batch.Events),
		"hasMore", batch.HasMore,
	)

	if !batch.HasMore {
		s.completeSync(ctx, socketID, deviceID, batch.NextSeq)
	}
}

// completeSync runs after the final batch (hasMore=false): drains
// the buffer with strict-> filter, emits each event in ASC order,
// transitions the device back to StateNormal.
//
// State transition happens AFTER buffer emit so any dispatch that
// arrives mid-flush still finds StateSyncing and buffers — but
// the events it buffers will never flush (next sync would be a
// fresh window). To narrow that race, the implementation order is:
//
//  1. Drain buffer (atomic — clears + returns under the lock).
//  2. Emit drained events.
//  3. Flip state to StateNormal.
//
// Between (1) and (3), new dispatches still buffer; those events
// go to a newly-empty buffer. After (3), new dispatches go
// realtime. The "events buffered during flush" case: those events
// survive until disconnect, at which point the buffer is
// disposed. The replay path on the next reconnect will pick them
// up from Cassandra (Phase 2 persistence is the safety net).
func (s *Service) completeSync(ctx context.Context, socketID, deviceID string, lastReplayedSeq int64) {
	buffered := s.sessions.DrainBuffer(deviceID, lastReplayedSeq)

	logger.Info("devicesync: complete; flushing buffer",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"lastReplayedSeq", lastReplayedSeq,
		"bufferedCount", len(buffered),
	)

	// Per-event-emit failures log + continue. One adapter blip
	// should not block the rest of the flush.
	for _, ev := range buffered {
		if err := s.emit.EmitToSocket(ctx, socketID, ev.WirePayload); err != nil {
			logger.Error("devicesync: buffered emit failed",
				"category", "DEVICE_SYNC",
				"deviceId", deviceID,
				"deviceSeq", ev.DeviceSeq,
				"wireEventName", ev.WireEventName,
				"error", err.Error(),
			)
		}
	}

	s.sessions.SetState(deviceID, devicesync.StateNormal)
}
