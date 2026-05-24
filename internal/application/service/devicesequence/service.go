// Package devicesequence allocates per-device monotonic sequence
// numbers via Redis INCR. Used exclusively by the EventDispatcher
// — business code never reaches this service directly.
//
// SEMANTICS:
//
//   - One Redis key per device: deviceevent.DeviceSeqKey(deviceID)
//     i.e. "device_seq:{deviceID}".
//   - Single allocation via GetNextSeq → atomic Redis INCR.
//   - Batch allocation via GetNextSeqBatch → pipelined INCRs in ONE
//     network round-trip (NOT N sequential INCRs — see the doc on
//     GetNextSeqBatch for the perf rationale).
//   - Read-without-increment via GetCurrentSeq → returns 0 for a
//     device that has never been allocated.
//
// In Phase 1, the sequence number flows onto the wire envelope. In
// future phases, clients use it to detect gaps and request replay.
//
// Onion: depends only on port.Cache (the typed cache abstraction) +
// the logger. No infrastructure imports.
package devicesequence

import (
	"context"
	"errors"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/pkg/logger"
)

// Service is the canonical DeviceSequenceService implementation.
// Stateless beyond its injected dependencies; safe for concurrent
// use (the atomicity comes from Redis INCR).
type Service struct {
	cache port.Cache
}

// NewService constructs the service from its single port dependency.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// GetNextSeq atomically allocates the next monotonic sequence
// number for one device. Single Redis INCR — the key is created
// with initial value 1 on first call; concurrent callers see
// distinct strictly-increasing values.
func (s *Service) GetNextSeq(ctx context.Context, deviceID string) (int64, error) {
	if deviceID == "" {
		return 0, errors.New("device-sequence: deviceID is required")
	}
	seq, err := s.cache.Incr(ctx, deviceevent.DeviceSeqKey(deviceID))
	if err != nil {
		logger.Error("device-sequence: INCR failed",
			"category", "SEQUENCE",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		return 0, fmt.Errorf("device-sequence: incr: %w", err)
	}
	return seq, nil
}

// GetNextSeqBatch allocates next sequences for many devices in ONE
// Redis round-trip via pipeline.
//
// WHY pipeline matters: without it, allocating sequences for N
// receiver devices is N sequential INCRs = N × Redis round-trip.
// For a typical multi-device fanout (≤6 devices), that's 6× the
// network latency. Pipeline packs all INCRs into ONE round-trip;
// Redis processes them atomically server-side and returns one
// batched reply.
//
// Returned map is keyed by deviceID; the order of input is
// preserved by the underlying IncrBatchValues call. Empty input
// returns an empty map (no Redis call).
func (s *Service) GetNextSeqBatch(ctx context.Context, deviceIDs []string) (map[string]int64, error) {
	if len(deviceIDs) == 0 {
		return map[string]int64{}, nil
	}

	keys := make([]string, len(deviceIDs))
	for i, id := range deviceIDs {
		if id == "" {
			return nil, errors.New("device-sequence: deviceID at index has empty value")
		}
		keys[i] = deviceevent.DeviceSeqKey(id)
	}

	values, err := s.cache.IncrBatchValues(ctx, keys)
	if err != nil {
		logger.Error("device-sequence: batch INCR failed",
			"category", "SEQUENCE",
			"deviceCount", len(deviceIDs),
			"error", err.Error(),
		)
		return nil, fmt.Errorf("device-sequence: incr batch: %w", err)
	}
	if len(values) != len(deviceIDs) {
		return nil, fmt.Errorf("device-sequence: batch length mismatch: got %d values for %d devices", len(values), len(deviceIDs))
	}

	out := make(map[string]int64, len(deviceIDs))
	for i, id := range deviceIDs {
		out[id] = values[i]
	}
	return out, nil
}

// GetCurrentSeq returns the current sequence WITHOUT incrementing.
// Returns 0 if the key doesn't exist (no sequence has ever been
// allocated for this device).
//
// Intended for debugging / observability — production dispatch
// flows use GetNextSeq / GetNextSeqBatch.
func (s *Service) GetCurrentSeq(ctx context.Context, deviceID string) (int64, error) {
	if deviceID == "" {
		return 0, errors.New("device-sequence: deviceID is required")
	}
	value, found, err := s.cache.Get(ctx, deviceevent.DeviceSeqKey(deviceID))
	if err != nil {
		logger.Error("device-sequence: GET failed",
			"category", "SEQUENCE",
			"deviceId", deviceID,
			"error", err.Error(),
		)
		return 0, fmt.Errorf("device-sequence: get: %w", err)
	}
	if !found {
		return 0, nil
	}
	var seq int64
	if _, err := fmt.Sscanf(string(value), "%d", &seq); err != nil {
		return 0, fmt.Errorf("device-sequence: parse %q: %w", string(value), err)
	}
	return seq, nil
}
