package config

import "time"

// NotificationBufferConfig tunes the in-memory batch buffer that
// coalesces send-notification Kafka publishes. Each gateway instance
// owns an independent buffer — no cross-instance coordination.
//
// Env values are raw integers (ms / seconds) rather than Go duration
// strings so operators can set NOTIFICATION_BUFFER_FLUSH_INTERVAL=200
// without quoting a duration unit.
type NotificationBufferConfig struct {
	// Size is the max number of buffered messages before an immediate
	// flush. Default 100.
	Size int `mapstructure:"NOTIFICATION_BUFFER_SIZE"`

	// FlushIntervalMs is the ticker interval in milliseconds. On each
	// tick a non-empty buffer is flushed. Default 200.
	FlushIntervalMs int `mapstructure:"NOTIFICATION_BUFFER_FLUSH_INTERVAL"`

	// ShutdownTimeoutSec is how long Stop waits for the final flush
	// before giving up. Default 5.
	ShutdownTimeoutSec int `mapstructure:"NOTIFICATION_BUFFER_SHUTDOWN_TIMEOUT"`
}

// FlushInterval returns the ticker duration.
func (c NotificationBufferConfig) FlushInterval() time.Duration {
	return time.Duration(c.FlushIntervalMs) * time.Millisecond
}

// ShutdownTimeout returns the Stop deadline.
func (c NotificationBufferConfig) ShutdownTimeout() time.Duration {
	return time.Duration(c.ShutdownTimeoutSec) * time.Second
}

// Validate enforces positive sizing / timing knobs.
func (c NotificationBufferConfig) Validate() error {
	if c.Size <= 0 {
		return invalidValue("NOTIFICATION_BUFFER_SIZE", "must be > 0")
	}
	if c.FlushIntervalMs <= 0 {
		return invalidValue("NOTIFICATION_BUFFER_FLUSH_INTERVAL", "must be > 0")
	}
	if c.ShutdownTimeoutSec <= 0 {
		return invalidValue("NOTIFICATION_BUFFER_SHUTDOWN_TIMEOUT", "must be > 0")
	}
	return nil
}
