package config

import "time"

// AsyncRunnerConfig describes the bounded worker pool that runs
// fire-and-forget tasks (e.g. the post-ACK DeviceHeartbeat gRPC call).
//
// Sizing guidance: Workers ≈ peak concurrent slow tasks the gateway can
// tolerate; QueueSize ≈ Workers × (peer latency / heartbeat interval).
// At a 25s heartbeat interval and 64 workers the default 10k buffer
// absorbs ~10x normal load before drop-on-full kicks in.
type AsyncRunnerConfig struct {
	TaskTimeout    time.Duration `mapstructure:"ASYNC_RUNNER_TASK_TIMEOUT"`
	ShutdownGrace  time.Duration `mapstructure:"ASYNC_RUNNER_SHUTDOWN_GRACE"`
	Workers        int           `mapstructure:"ASYNC_RUNNER_WORKERS"`
	QueueSize      int           `mapstructure:"ASYNC_RUNNER_QUEUE_SIZE"`
}

// Validate enforces sane bounds.
func (c AsyncRunnerConfig) Validate() error {
	if c.TaskTimeout <= 0 {
		return invalidValue("ASYNC_RUNNER_TASK_TIMEOUT", "must be > 0")
	}
	if c.ShutdownGrace <= 0 {
		return invalidValue("ASYNC_RUNNER_SHUTDOWN_GRACE", "must be > 0")
	}
	if c.Workers <= 0 {
		return invalidValue("ASYNC_RUNNER_WORKERS", "must be > 0")
	}
	if c.QueueSize <= 0 {
		return invalidValue("ASYNC_RUNNER_QUEUE_SIZE", "must be > 0")
	}
	return nil
}
