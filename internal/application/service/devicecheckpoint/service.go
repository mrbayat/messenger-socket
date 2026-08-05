// Package devicecheckpoint is the application-layer orchestrator
// for the device sequence checkpoint write path.
//
// One method (Checkpoint) — reads the substrate's allocated seq
// for the device (Redis), publishes a checkpoint message to Kafka
// topic device-check-point (key = deviceId). Lives between the
// disconnect handler and the two collaborators so the handler
// depends on ONE service instead of two (DeviceSequenceService +
// the Kafka publisher).
//
// Best-effort semantics: a checkpoint failure (Redis OR Kafka) is
// logged + swallowed. Losing a checkpoint is recoverable — the
// next disconnect re-publishes — and must not block the rest of
// disconnect cleanup. The disconnect handler runs this on the
// AsyncRunner so even a slow publish path doesn't delay the
// in-process socket teardown.
package devicecheckpoint

import (
	"context"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/service/devicecheckpointpublisher"
	"socket-gateway-service/internal/application/service/devicesequence"
	"socket-gateway-service/internal/domain/devicecheckpoint"
)

// Service orchestrates the read-current-seq + publish-checkpoint
// pair.
type Service struct {
	seq       *devicesequence.Service
	publisher *devicecheckpointpublisher.Service
}

// NewService wires the orchestrator from its two collaborators.
func NewService(seq *devicesequence.Service, publisher *devicecheckpointpublisher.Service) *Service {
	return &Service{seq: seq, publisher: publisher}
}

// Checkpoint publishes the device's current seq + the wall-clock
// timestamp as a checkpoint message on device-check-point.
//
// The seq comes from DeviceSequenceService.GetCurrentSeq — a
// Redis GET (NOT INCR), so this method does not perturb the
// substrate's sequence cursor. A device that never allocated a
// seq returns 0; the message will record 0, which correctly says
// "this device has seen no events".
//
// Fire-and-forget at the call-site contract: every handled
// outcome (Redis read failure, Kafka publish failure) logs +
// continues. Empty deviceID is logged + skipped.
func (s *Service) Checkpoint(ctx context.Context, deviceID string) {
	if deviceID == "" {
		// Defensive: log + skip. The disconnect handler resolves
		// deviceID from the stored session before calling here;
		// an empty value means a programmer error upstream.
		slog.Warn("device-checkpoint: empty deviceID; skipping",
			"category", "DEVICE_CHECKPOINT",
		)
		return
	}

	currentSeq, err := s.seq.GetCurrentSeq(ctx, deviceID)
	if err != nil {
		// Redis read failure — log + skip. The next disconnect
		// retries; until then the checkpoint is stale.
		slog.Warn("device-checkpoint: read current seq failed; skipping publish",
			"category", "DEVICE_CHECKPOINT",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		return
	}

	msg := devicecheckpoint.Message{
		DeviceID:       deviceID,
		LastDeviceSeq:  currentSeq,
		CheckpointedAt: time.Now().UTC().Format(time.RFC3339Nano),
	}

	if err := s.publisher.Publish(ctx, msg); err != nil {
		// Publisher already logged with full context; nothing
		// else to do here. Best-effort by contract.
		return
	}

	slog.Debug("device-checkpoint: published",
		"category", "DEVICE_CHECKPOINT",
		"deviceId", deviceID,
		"lastDeviceSeq", currentSeq,
	)
}
