// Package devicecheckpoint is the application-layer orchestrator
// for the device_seq_checkpoint write path.
//
// One method (Checkpoint) — reads the substrate's allocated seq
// for the device (Redis), writes the checkpoint row (Cassandra).
// Lives between the disconnect handler and the two persistence
// layers so the handler depends on ONE collaborator instead of
// two (DeviceSequenceService + the repository).
//
// Best-effort semantics: a checkpoint failure (Redis OR Cassandra)
// is logged + swallowed. Losing a checkpoint is recoverable — the
// next disconnect re-writes — and must not block the rest of
// disconnect cleanup. The disconnect handler runs this on the
// AsyncRunner so even a slow Cassandra path doesn't delay the
// in-process socket teardown.
package devicecheckpoint

import (
	"context"
	"time"

	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/domain/devicecheckpoint"
	"socket-gateway-service/pkg/logger"
)

// Service orchestrates the read-current-seq + upsert-checkpoint
// pair.
type Service struct {
	seq  *devicesequence.Service
	repo devicecheckpoint.Repository
}

// NewService wires the orchestrator from its two collaborators.
func NewService(seq *devicesequence.Service, repo devicecheckpoint.Repository) *Service {
	return &Service{seq: seq, repo: repo}
}

// Checkpoint writes the device's current seq + the wall-clock
// timestamp as a checkpoint row.
//
// The seq comes from DeviceSequenceService.GetCurrentSeq — a
// Redis GET (NOT INCR), so this method does not perturb the
// substrate's sequence cursor. A device that never allocated a
// seq returns 0; the checkpoint row will record 0, which
// correctly says "this device has seen no events".
//
// Fire-and-forget at the call-site contract: returns nil for
// every handled outcome (Redis read failure, Cassandra upsert
// failure). Both failure paths log + continue. Non-nil is
// reserved for empty-deviceID (defensive — the caller's contract
// is to pass a real deviceID).
func (s *Service) Checkpoint(ctx context.Context, deviceID string) {
	if deviceID == "" {
		// Defensive: log + skip. The disconnect handler resolves
		// deviceID from the stored session before calling here;
		// an empty value means a programmer error upstream.
		logger.Warn("device-checkpoint: empty deviceID; skipping",
			"category", "DEVICE_CHECKPOINT",
		)
		return
	}

	currentSeq, err := s.seq.GetCurrentSeq(ctx, deviceID)
	if err != nil {
		// Redis read failure — log + skip. The next disconnect
		// retries; until then the checkpoint is stale.
		logger.Warn("device-checkpoint: read current seq failed; skipping upsert",
			"category", "DEVICE_CHECKPOINT",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		return
	}

	cp := devicecheckpoint.Checkpoint{
		DeviceID:       deviceID,
		LastDeviceSeq:  currentSeq,
		CheckpointedAt: time.Now().UTC(),
	}

	if err := s.repo.Upsert(ctx, cp); err != nil {
		// Repository already logged with full context; nothing
		// else to do here. Best-effort by contract.
		return
	}

	logger.Debug("device-checkpoint: upserted",
		"category", "DEVICE_CHECKPOINT",
		"deviceId", deviceID,
		"lastDeviceSeq", currentSeq,
	)
}
