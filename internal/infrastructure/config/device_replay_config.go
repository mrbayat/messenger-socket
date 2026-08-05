package config

// DeviceReplayConfig holds the runtime knobs historically used by
// Phase 3 device replay. BatchSize is retained for config
// compatibility; page size for LoadBatch is now owned by the
// upstream DeviceEventStore gRPC service.
//
// Default 100 (applied at Load time when the env var is unset).
type DeviceReplayConfig struct {
	BatchSize int `mapstructure:"DEVICE_REPLAY_BATCH_SIZE"`
}

// Validate rejects non-positive batch sizes.
func (c DeviceReplayConfig) Validate() error {
	if c.BatchSize <= 0 {
		return invalidValue("DEVICE_REPLAY_BATCH_SIZE", "must be > 0")
	}
	return nil
}
