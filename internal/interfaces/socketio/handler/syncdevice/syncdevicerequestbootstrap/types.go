package syncdevicerequestbootstrap

// ScopeLastMessageCount is the env-sourced sync-scope last-message
// count advertised to the primary device. A distinct type so Wire
// injects the configured value unambiguously; supplied by the
// composition root's provideBootstrapScopeLastMessageCount.
type ScopeLastMessageCount int

// BootstrapTimeout is the env-sourced wait window (seconds) advertised
// to the web client as bootstrapTimeout. A distinct type so Wire
// injects the configured value unambiguously.
type BootstrapTimeout int

// bootstrapStartedData is the data block of the
// sync:device:bootstrap:started frame (rides inside the standard
// {event, status, data} envelope).
type bootstrapStartedData struct {
	SessionID        string `json:"sessionId"`
	Status           string `json:"status"`
	PrimaryDeviceID  string `json:"primaryDeviceId"`
	PrimaryStatus    string `json:"primaryStatus"`
	NextBatchIndex   int    `json:"nextBatchIndex"`
	BootstrapTimeout int    `json:"bootstrapTimeout"`
}

// syncErrorData is the data block of a sync:error frame: a single
// client-facing code, matching the sync subdomain's error contract.
type syncErrorData struct {
	Code string `json:"code"`
}

// bootstrapRequestedData is the data block of the
// sync:device:bootstrap:requested frame sent to the ONLINE primary
// (mobile) device. targetDeviceId is the REQUESTING web device — the
// device the eventual sync is for.
type bootstrapRequestedData struct {
	SessionID      string         `json:"sessionId"`
	TargetDeviceID string         `json:"targetDeviceId"`
	Status         string         `json:"status"`
	NextBatchIndex int            `json:"nextBatchIndex"`
	Timestamp      int64          `json:"timestamp"`
	Scope          bootstrapScope `json:"scope"`
}

// bootstrapScope describes the sync scope advertised to the primary
// device. Phase 3 fixes mode to "recent_per_chat"; lastMessageCount is
// env-configured.
type bootstrapScope struct {
	Mode             string `json:"mode"`
	LastMessageCount int    `json:"lastMessageCount"`
}
