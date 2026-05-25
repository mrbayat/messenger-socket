package config

// DeviceReplayConfig holds the runtime knobs for the Phase 3
// devicereplay service. BatchSize bounds the Cassandra page-fetch
// per DEVICE_SYNC_NEXT cycle: small enough that one query stays
// cheap; large enough that catch-up from a long offline window
// completes in a few round-trips without flooding the client.
//
// Default 100 (applied at Load time when the env var is unset)
// matches the value the Phase 3 substrate was originally built
// against — keeping production untouched when this knob ships.
type DeviceReplayConfig struct {
	BatchSize int `mapstructure:"DEVICE_REPLAY_BATCH_SIZE"`
}

// Validate rejects non-positive batch sizes — a zero or negative
// limit would make every replay query return zero rows and stall
// the sync loop. There is no high ceiling here because Cassandra
// rejects absurdly large LIMITs at the protocol layer; product
// tuning lands well inside that bound.
func (c DeviceReplayConfig) Validate() error {
	if c.BatchSize <= 0 {
		return invalidValue("DEVICE_REPLAY_BATCH_SIZE", "must be > 0")
	}
	return nil
}
