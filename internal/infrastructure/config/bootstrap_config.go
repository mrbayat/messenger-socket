package config

// BootstrapConfig holds the runtime knobs for the device bootstrap-sync
// flow. Phase 3 exposes only the sync-scope window; future fields
// (batch size, scope mode overrides) land here.
type BootstrapConfig struct {
	// ScopeWindowHours is the time window (in hours) advertised in the
	// sync:device:bootstrap:requested scope. Default 24 (applied at
	// Load time when the env var is unset). A non-positive value is
	// soft-corrected to the default by the composition-root provider
	// rather than failing startup — this knob is advisory scope
	// metadata, not a safety-critical limit, so it is intentionally
	// NOT part of the hard Config.Validate chain.
	ScopeWindowHours int `mapstructure:"BOOTSTRAP_SCOPE_WINDOW_HOURS"`
}
