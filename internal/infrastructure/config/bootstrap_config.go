package config

// BootstrapConfig holds the runtime knobs for the device bootstrap-sync
// flow. Phase 3 exposes the sync-scope last-message count and the chats
// batch size; future fields (scope mode overrides) land here.
type BootstrapConfig struct {
	// LastMessageCount is the number of recent messages per chat
	// advertised in the sync:device:bootstrap:requested /
	// sync:device:bootstrap:start_transfer scope. Default 50 (applied
	// at Load time when the env var is unset). A non-positive value is
	// soft-corrected to the default by the composition-root provider
	// rather than failing startup — this knob is advisory scope
	// metadata, not a safety-critical limit, so it is intentionally
	// NOT part of the hard Config.Validate chain.
	LastMessageCount int `mapstructure:"BOOTSTRAP_SCOPE_LAST_MESSAGE_COUNT"`

	// ChatsBatchSize is the fixed number of chats per transfer batch
	// used to derive totalBatches = ceil(chatsCount / ChatsBatchSize)
	// when a SyncDeviceBootstrapAccepted event is processed. Must be a
	// positive integer; default 100 (applied at Load time when the env
	// var is unset). A non-positive value is soft-corrected to the
	// default by the composition-root provider (provideChatsBatchSize),
	// mirroring LastMessageCount — so a misconfigured knob degrades
	// gracefully instead of failing startup or dividing by zero.
	ChatsBatchSize int `mapstructure:"CHATS_BATCH_SIZE"`

	// EstimatedSecondsPerBatch is the advisory seconds-per-batch
	// multiplier used to compute estimatedDuration for the web
	// device's sync:device:bootstrap:accepted frame
	// (estimatedDuration = min(TotalBatches * EstimatedSecondsPerBatch,
	// EstimatedDurationMax)). Fractional values are allowed (e.g. 1.5).
	// Default 1.2 when the env var is unset. A non-positive value is
	// soft-corrected to the default by the composition-root provider.
	EstimatedSecondsPerBatch float64 `mapstructure:"BOOTSTRAP_ESTIMATED_SECONDS_PER_BATCH"`

	// EstimatedDurationMax is the ceiling (seconds) applied to
	// estimatedDuration. Default 10 when the env var is unset. A
	// non-positive value is soft-corrected to the default by the
	// composition-root provider.
	EstimatedDurationMax float64 `mapstructure:"BOOTSTRAP_ESTIMATED_DURATION_MAX"`

	// TimeoutSeconds is the advisory wait window (seconds) advertised
	// to the web client in sync:device:bootstrap:started as
	// bootstrapTimeout. Default 5 when the env var is unset. A
	// non-positive value is soft-corrected to the default by the
	// composition-root provider.
	TimeoutSeconds int `mapstructure:"BOOTSTRAP_TIMEOUT"`
}
