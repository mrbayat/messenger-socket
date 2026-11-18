package config

// IdentifyConfig holds the runtime knobs for the IDENTIFY handler's
// IDENTIFY_ACK config block: the heartbeat cadence plus the client's
// reconnect backoff policy. All values are env-sourced with defaults
// applied at Load time; they are advisory client-tuning metadata, so
// they are intentionally NOT part of the hard Config.Validate chain.
type IdentifyConfig struct {
	// HeartbeatIntervalMs is the BASE heartbeat interval (in
	// milliseconds) advertised to the client in IDENTIFY_ACK, before
	// the handler adds its fixed [100,999]ms jitter. Default 30000. A
	// non-positive value is soft-corrected to the default by the
	// composition-root provider rather than failing startup.
	HeartbeatIntervalMs int `mapstructure:"IDENTIFY_HEARTBEAT_INTERVAL_MS"`

	// InitialDelayMs is the client's first reconnect-backoff delay in
	// milliseconds. Default 1000.
	InitialDelayMs int `mapstructure:"IDENTIFY_INITIAL_DELAY_MS"`

	// MaxDelayMs caps the reconnect-backoff delay in milliseconds.
	// Default 30000.
	MaxDelayMs int `mapstructure:"IDENTIFY_MAX_DELAY_MS"`

	// BackoffMultiplier is the per-attempt multiplier applied to the
	// reconnect delay. Float to allow fractional growth (e.g. 1.5).
	// Default 2.
	BackoffMultiplier float64 `mapstructure:"IDENTIFY_BACKOFF_MULTIPLIER"`

	// JitterPercentage is the +/- jitter (as a percent) the client
	// applies to each backoff delay. Default 20.
	JitterPercentage int `mapstructure:"IDENTIFY_JITTER_PERCENTAGE"`

	// MaxAttempts caps reconnect attempts. 0 means UNLIMITED, so it is
	// passed through verbatim (NOT soft-corrected like the heartbeat).
	// Default 0.
	MaxAttempts int `mapstructure:"IDENTIFY_MAX_ATTEMPTS"`

	// ContactsMaxPhoneNumbers is the max phone numbers the client may
	// send in one contacts-sync request. Advertised on
	// IDENTIFY_ACK.config.contacts.maxPhoneNumbers. Default 300. A
	// non-positive value is soft-corrected to 300 by the provider.
	ContactsMaxPhoneNumbers int `mapstructure:"IDENTIFY_CONTACTS_MAX_PHONE_NUMBERS"`

	// DirectMessageEditWindowMinutes is how many minutes after sending
	// a DIRECT message its sender may still edit it. Advertised on
	// IDENTIFY_ACK.config.chat.directMessageEditWindowMinutes. Default
	// 30. A non-positive value is soft-corrected to 30 by the provider.
	DirectMessageEditWindowMinutes int `mapstructure:"IDENTIFY_DIRECT_MESSAGE_EDIT_WINDOW_MINUTES"`

	// GroupMessageInfoWindowDays is how many days after a group message
	// is stored the client may call group:message:info for it.
	// Advertised on IDENTIFY_ACK.config.chat.groupMessageInfoWindowDays.
	// Default 7. A non-positive value is soft-corrected to 7 by the
	// provider.
	GroupMessageInfoWindowDays int `mapstructure:"IDENTIFY_GROUP_MESSAGE_INFO_WINDOW_DAYS"`

	// FileRetentionDays is how many days uploaded chat files remain
	// available on the server. Advertised on
	// IDENTIFY_ACK.config.chat.fileRetentionDays. Default 60. A
	// non-positive value is soft-corrected to 60 by the provider.
	FileRetentionDays int `mapstructure:"IDENTIFY_FILE_RETENTION_DAYS"`

	// CallIncomingMissedAfterSeconds is how many seconds after a call
	// started (call:incoming timestamp) the client shows a replayed
	// call:incoming as missed without asking call:status. Advertised on
	// IDENTIFY_ACK.config.call.incomingMissedAfterSeconds. Default 120. A
	// non-positive value is soft-corrected to 120 by the provider.
	CallIncomingMissedAfterSeconds int `mapstructure:"IDENTIFY_CALL_INCOMING_MISSED_AFTER_SECONDS"`
}
