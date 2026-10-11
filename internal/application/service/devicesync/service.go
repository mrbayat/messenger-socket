// Package devicesync is the orchestration layer for Phase 3 sync:
// IDENTIFY-side sync detection + replay-batch emission and client-
// driven pagination via DEVICE_SYNC_NEXT.
//
// The two public methods correspond to the sync-lifecycle hooks:
//
//   - OnIdentify     — at IDENTIFY: load the first page after the
//     client's lastDeviceEventSeq; emit it only when non-empty.
//   - EmitNextBatch  — at DEVICE_SYNC_NEXT: load + emit the next
//     batch (always, even when empty); log completion on
//     hasMore=false.
//
// The replay decision is DeviceEventStore-only: a device is behind
// exactly when LoadBatch returns rows after its lastDeviceEventSeq.
// No Redis counter is consulted.
//
// Realtime events that arrive while a device is replaying are NOT
// buffered — the substrate's dispatcher delivers them directly. Offline
// recovery is DeviceEventStore-backed replay alone; persisted events
// are re-read on reconnect via gRPC LoadBatch.
package devicesync

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/devicereplay"
	"socket-gateway-service/internal/domain/event"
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
// injected dependencies; safe for concurrent use across sockets.
type Service struct {
	replay   *devicereplay.Service
	dispatch dispatcher.Dispatcher
}

// NewService wires the sync service.
func NewService(
	replay *devicereplay.Service,
	dispatch dispatcher.Dispatcher,
) *Service {
	return &Service{
		replay:   replay,
		dispatch: dispatch,
	}
}

// OnIdentify is the sync hook called from the IDENTIFY handler
// AFTER auth, room-join, and IDENTIFY_ACK emit.
//
// One LoadBatch(deviceID, lastDeviceEventSeq) decides and serves:
//
//   - empty page → no replay required; nothing is emitted (an
//     up-to-date device never receives an empty DEVICE_EVENT_BATCH
//     at IDENTIFY).
//
//   - page whose rows were all skipped (Events empty, Skipped > 0)
//     → still a replay: emit the empty batch so the client gets the
//     advanced nextSeq and, on hasMore, keeps paging.
//
//   - non-empty page → emit it as the first DEVICE_EVENT_BATCH.
//     The client drives later pages via DEVICE_SYNC_NEXT. Realtime
//     dispatches during replay are delivered directly (not buffered).
//
// Fire-and-forget at the API level: returns nil even on replay
// load failure (the failure path emits INTERNAL_SERVER_ERROR to
// the originating socket; the client retries via reconnect).
func (s *Service) OnIdentify(ctx context.Context, socketID, deviceID string, lastDeviceEventSeq int64) error {
	batch, err := s.replay.LoadBatch(ctx, deviceID, lastDeviceEventSeq)
	if err != nil {
		s.emitLoadFailure(ctx, socketID, deviceID, lastDeviceEventSeq, err)
		return nil
	}

	if len(batch.Events) == 0 && batch.Skipped == 0 {
		slog.Info("devicesync: no replay required",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"lastDeviceEventSeq", lastDeviceEventSeq,
		)
		return nil
	}

	slog.Info("devicesync: replay required",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"lastDeviceEventSeq", lastDeviceEventSeq,
		"count", len(batch.Events),
		"skipped", batch.Skipped,
	)
	s.emitBatch(ctx, socketID, deviceID, lastDeviceEventSeq, batch)
	return nil
}

// EmitNextBatch loads the next page via DeviceEventStore gRPC,
// emits it via the originating socket, and (on hasMore=false) logs
// replay completion. Called from the DEVICE_SYNC_NEXT handler; the
// page is emitted even when empty (the next contract always answers).
//
// Errors are isolated inside this method — the caller's
// fire-and-forget contract is preserved. On error: emit
// INTERNAL_SERVER_ERROR to the originating socket; the client must
// retry the replay via reconnect.
func (s *Service) EmitNextBatch(ctx context.Context, socketID, deviceID string, afterSeq int64) {
	batch, err := s.replay.LoadBatch(ctx, deviceID, afterSeq)
	if err != nil {
		s.emitLoadFailure(ctx, socketID, deviceID, afterSeq, err)
		return
	}
	s.emitBatch(ctx, socketID, deviceID, afterSeq, batch)
}

// emitLoadFailure logs a LoadBatch failure and emits
// INTERNAL_SERVER_ERROR to the originating socket. The client
// surfaces it and the SDK reconnects to re-drive replay.
func (s *Service) emitLoadFailure(ctx context.Context, socketID, deviceID string, afterSeq int64, err error) {
	slog.Error("devicesync: load batch failed",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"afterSeq", afterSeq,
		"error", err.Error(),
	)
	_ = s.dispatch.EmitLocal(ctx, socketID, response.SuccessEmpty(event.InternalServerError))
}

// emitBatch emits one loaded page as DEVICE_EVENT_BATCH and logs
// replay completion on hasMore=false.
func (s *Service) emitBatch(ctx context.Context, socketID, deviceID string, afterSeq int64, batch devicereplay.Batch) {
	wirePayload := response.Success(event.DeviceEventBatch, DeviceEventBatchData{
		Events:  batch.Events,
		NextSeq: batch.NextSeq,
		HasMore: batch.HasMore,
	})

	if err := s.dispatch.EmitLocal(ctx, socketID, wirePayload); err != nil {
		slog.Error("devicesync: emit batch failed",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"afterSeq", afterSeq,
			"nextSeq", batch.NextSeq,
			"hasMore", batch.HasMore,
			"error", err.Error(),
		)
		// Emit-failure is best-effort; persisted events remain
		// available via DeviceEventStore; the client retries via
		// reconnect.
		return
	}

	slog.Debug("devicesync: batch emitted",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"afterSeq", afterSeq,
		"nextSeq", batch.NextSeq,
		"count", len(batch.Events),
		"hasMore", batch.HasMore,
	)

	if !batch.HasMore {
		// Replay complete. Nothing to flush — realtime events were
		// delivered directly throughout the replay (no buffering).
		slog.Info("devicesync: replay complete",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"lastReplayedSeq", batch.NextSeq,
		)
	}
}
