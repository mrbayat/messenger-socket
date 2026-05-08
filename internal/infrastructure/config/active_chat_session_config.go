package config

import "time"

// ActiveChatSessionConfig holds the runtime knobs for the
// ActiveChatSessionService. Phase 9 only exposes TTL; future fields
// (per-chat-type TTL overrides, sliding-vs-absolute behaviour) land
// here.
type ActiveChatSessionConfig struct {
	TTL time.Duration `mapstructure:"ACTIVE_CHAT_SESSION_TTL"`
}

// Validate enforces a strictly positive TTL — a zero TTL would mean
// "store forever" in Redis, which is never what the active-chat
// semantics want.
func (c ActiveChatSessionConfig) Validate() error {
	if c.TTL <= 0 {
		return invalidValue("ACTIVE_CHAT_SESSION_TTL", "must be > 0")
	}
	return nil
}
