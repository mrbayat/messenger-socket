package config

// BootstrapConfig holds the runtime knobs for the device bootstrap-sync
// flow. Phase 3 exposes the sync-scope window and the chats batch size;
// future fields (scope mode overrides) land here.
type BootstrapConfig struct {
	// ScopeWindowHours is the time window (in hours) advertised in the
	// sync:device:bootstrap:requested scope. Default 24 (applied at
	// Load time when the env var is unset). A non-positive value is
	// soft-corrected to the default by the composition-root provider
	// rather than failing startup — this knob is advisory scope
	// metadata, not a safety-critical limit, so it is intentionally
	// NOT part of the hard Config.Validate chain.
	ScopeWindowHours int `mapstructure:"BOOTSTRAP_SCOPE_WINDOW_HOURS"`

	// ChatsBatchSize is the fixed number of chats per transfer batch
	// used to derive totalBatches = ceil(chatsCount / ChatsBatchSize)
	// when a SyncDeviceBootstrapAccepted event is processed. Must be a
	// positive integer; default 100 (applied at Load time when the env
	// var is unset). A non-positive value is soft-corrected to the
	// default by the composition-root provider (provideChatsBatchSize),
	// mirroring ScopeWindowHours — so a misconfigured knob degrades
	// gracefully instead of failing startup or dividing by zero.
	ChatsBatchSize int `mapstructure:"CHATS_BATCH_SIZE"`
}
