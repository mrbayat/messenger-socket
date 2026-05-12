package config

import "time"

// OutboxConfig is the env-driven configuration for the
// transactional outbox processor. Field-level tunable rationale
// lives in docs/outbox-processor.md section 3.
type OutboxConfig struct {
	BatchSize        int           `mapstructure:"OUTBOX_BATCH_SIZE"`
	PollInterval     time.Duration `mapstructure:"OUTBOX_POLL_INTERVAL"`
	WorkerCount      int           `mapstructure:"OUTBOX_WORKER_COUNT"`
	PublishTimeout   time.Duration `mapstructure:"OUTBOX_PUBLISH_TIMEOUT"`
	MaxAttempts      int           `mapstructure:"OUTBOX_MAX_ATTEMPTS"`
	CleanupInterval  time.Duration `mapstructure:"OUTBOX_CLEANUP_INTERVAL"`
	CleanupRetention time.Duration `mapstructure:"OUTBOX_CLEANUP_RETENTION"`
	CleanupBatchSize int           `mapstructure:"OUTBOX_CLEANUP_BATCH_SIZE"`
}

// Validate enforces field presence and basic sanity. Zero / negative
// values are rejected — the processor's applyDefaults() helper is a
// defence-in-depth fallback, not an excuse to ship blank config.
func (c OutboxConfig) Validate() error {
	if c.BatchSize <= 0 {
		return invalidValue("OUTBOX_BATCH_SIZE", "must be > 0")
	}
	if c.PollInterval <= 0 {
		return invalidValue("OUTBOX_POLL_INTERVAL", "must be > 0")
	}
	if c.WorkerCount <= 0 {
		return invalidValue("OUTBOX_WORKER_COUNT", "must be > 0")
	}
	if c.PublishTimeout <= 0 {
		return invalidValue("OUTBOX_PUBLISH_TIMEOUT", "must be > 0")
	}
	if c.MaxAttempts <= 0 {
		return invalidValue("OUTBOX_MAX_ATTEMPTS", "must be > 0")
	}
	// CleanupInterval == 0 is allowed and means "no cleanup".
	if c.CleanupInterval < 0 {
		return invalidValue("OUTBOX_CLEANUP_INTERVAL", "must be >= 0 (0 disables)")
	}
	if c.CleanupRetention <= 0 {
		return invalidValue("OUTBOX_CLEANUP_RETENTION", "must be > 0")
	}
	if c.CleanupBatchSize <= 0 {
		return invalidValue("OUTBOX_CLEANUP_BATCH_SIZE", "must be > 0")
	}
	return nil
}
