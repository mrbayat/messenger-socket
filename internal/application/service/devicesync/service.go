// Package devicesync is the orchestration layer for Phase 3 sync:
// IDENTIFY-side sync detection + replay-batch emission and client-
// driven pagination via DEVICE_SYNC_NEXT.
//
// The two public methods correspond to the sync-lifecycle hooks:
//
//   - OnIdentify     — at IDENTIFY: detect sync requirement, emit the
//     first replay batch.
//   - EmitNextBatch  — at DEVICE_SYNC_NEXT: load + emit the next
//     batch; log completion on hasMore=false.
//
// Realtime events that arrive while a device is replaying are NOT
// buffered — the substrate's dispatcher delivers them directly. Offline
// recovery is DeviceEventStore-backed replay alone; persisted events
// are re-read on reconnect via gRPC LoadBatch.
package devicesync

import (
	"context"
	"fmt"
	"log/slog"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/devicereplay"
	"socket-gateway-service/internal/application/service/devicesequence"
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
	seq      *devicesequence.Service
	dispatch dispatcher.Dispatcher
}

// NewService wires the sync service.
func NewService(
	replay *devicereplay.Service,
	seq *devicesequence.Service,
	dispatch dispatcher.Dispatcher,
) *Service {
	return &Service{
		replay:   replay,
		seq:      seq,
		dispatch: dispatch,
	}
}

// OnIdentify is the sync hook called from the IDENTIFY handler
// AFTER auth, room-join, and IDENTIFY_ACK emit.
//
// Decision tree:
//
//   - currentDeviceSeq ≤ lastDeviceEventSeq → no replay required;
//     realtime dispatch already flows straight to the wire.
//
//   - currentDeviceSeq > lastDeviceEventSeq → replay required: load +
//     emit the first batch. Realtime dispatches during replay are
//     delivered directly (not buffered).
//
// Fire-and-forget at the API level: returns nil even on replay
// load failure (the failure path emits INTERNAL_SERVER_ERROR to
// the originating socket; the client retries via reconnect).
func (s *Service) OnIdentify(ctx context.Context, socketID, deviceID string, lastDeviceEventSeq int64) error {
	currentSeq, err := s.seq.GetCurrentSeq(ctx, deviceID)
	if err != nil {
		slog.Error("devicesync: read current seq failed",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		// Fail-open: treat as no-replay-needed; realtime proceeds.
		// A transient Redis blip should not block IDENTIFY.
		return nil
	}

	fmt.Println("OnIdentify last device", "currentSeq :", currentSeq, "lastDeviceEventSeq : ", lastDeviceEventSeq)
	if currentSeq <= lastDeviceEventSeq {
		slog.Info("devicesync: no replay required",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"lastDeviceEventSeq", lastDeviceEventSeq,
			"currentSeq", currentSeq,
		)
		return nil
	}

	slog.Info("devicesync: replay required",
		"category", "DEVICE_SYNC",
		"deviceId", deviceID,
		"lastDeviceEventSeq", lastDeviceEventSeq,
		"currentSeq", currentSeq,
	)
	// Load + emit the first batch. Subsequent batches are
	// pull-driven by the client (DEVICE_SYNC_NEXT).
	s.EmitNextBatch(ctx, socketID, deviceID, lastDeviceEventSeq)
	return nil
}

// EmitNextBatch loads the next page via DeviceEventStore gRPC,
// emits it via the originating socket, and (on hasMore=false) logs
// replay completion.
//
// Called from:
//   - OnIdentify (for the first batch).
//   - DEVICE_SYNC_NEXT handler (for every subsequent batch).
//
// Errors are isolated inside this method — the caller's
// fire-and-forget contract is preserved. On error: emit
// INTERNAL_SERVER_ERROR to the originating socket; the client must
// retry the replay via reconnect.
func (s *Service) EmitNextBatch(ctx context.Context, socketID, deviceID string, afterSeq int64) {
	batch, err := s.replay.LoadBatch(ctx, deviceID, afterSeq)
	if err != nil {
		slog.Error("devicesync: load batch failed",
			"category", "DEVICE_SYNC",
			"deviceId", deviceID,
			"afterSeq", afterSeq,
			"error", err.Error(),
		)
		// The client surfaces the INTERNAL_SERVER_ERROR and the SDK
		// reconnects to re-drive replay.
		_ = s.dispatch.EmitLocal(ctx, socketID, response.SuccessEmpty(event.InternalServerError))
		return
	}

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
