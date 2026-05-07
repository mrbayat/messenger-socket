package config

import (
	"strings"
	"time"
)

// WebSocketConfig describes everything the WS transport, registry, and Redis
// adapter need at startup. Values come from env so operators can tune them
// without a code change.
type WebSocketConfig struct {
	Path             string        `mapstructure:"WS_PATH"`
	PingInterval     time.Duration `mapstructure:"WS_PING_INTERVAL"`
	PingTimeout      time.Duration `mapstructure:"WS_PING_TIMEOUT"`
	MaxMessageSize   int64         `mapstructure:"WS_MAX_MESSAGE_SIZE"`
	WriteBufferSize  int           `mapstructure:"WS_WRITE_BUFFER_SIZE"`
	ReadBufferSize   int           `mapstructure:"WS_READ_BUFFER_SIZE"`
	WriteTimeout     time.Duration `mapstructure:"WS_WRITE_TIMEOUT"`
	HandshakeTimeout time.Duration `mapstructure:"WS_HANDSHAKE_TIMEOUT"`
	SendQueueSize    int           `mapstructure:"WS_SEND_QUEUE_SIZE"`
	RegistryShards   int           `mapstructure:"WS_REGISTRY_SHARDS"`

	CORSAllowedOrigins   []string `mapstructure:"WS_CORS_ALLOWED_ORIGINS"`
	CORSAllowCredentials bool     `mapstructure:"WS_CORS_ALLOW_CREDENTIALS"`

	AdapterChannelPrefix string `mapstructure:"WS_ADAPTER_CHANNEL_PREFIX"`
	AdapterPubSubBuffer  int    `mapstructure:"WS_ADAPTER_PUBSUB_BUFFER"`
}

// AllowsAnyOrigin reports whether CORS is configured to accept any origin.
// "*" anywhere in the list (after trim) is treated as wildcard.
func (c WebSocketConfig) AllowsAnyOrigin() bool {
	for _, o := range c.CORSAllowedOrigins {
		if strings.TrimSpace(o) == "*" {
			return true
		}
	}
	return false
}

// Validate enforces field presence and sanity bounds. The bounds catch
// common misconfigurations (zero-sized buffers, ping timeout >= interval)
// that would otherwise manifest as confusing runtime failures.
func (c WebSocketConfig) Validate() error {
	if c.Path == "" || !strings.HasPrefix(c.Path, "/") {
		return invalidValue("WS_PATH", "must start with '/'")
	}
	if c.PingInterval <= 0 {
		return invalidValue("WS_PING_INTERVAL", "must be > 0")
	}
	if c.PingTimeout <= 0 {
		return invalidValue("WS_PING_TIMEOUT", "must be > 0")
	}
	if c.PingTimeout >= c.PingInterval {
		return invalidValue("WS_PING_TIMEOUT", "must be < WS_PING_INTERVAL")
	}
	if c.MaxMessageSize <= 0 {
		return invalidValue("WS_MAX_MESSAGE_SIZE", "must be > 0")
	}
	if c.WriteBufferSize <= 0 {
		return invalidValue("WS_WRITE_BUFFER_SIZE", "must be > 0")
	}
	if c.ReadBufferSize <= 0 {
		return invalidValue("WS_READ_BUFFER_SIZE", "must be > 0")
	}
	if c.WriteTimeout <= 0 {
		return invalidValue("WS_WRITE_TIMEOUT", "must be > 0")
	}
	if c.HandshakeTimeout <= 0 {
		return invalidValue("WS_HANDSHAKE_TIMEOUT", "must be > 0")
	}
	if c.SendQueueSize <= 0 {
		return invalidValue("WS_SEND_QUEUE_SIZE", "must be > 0")
	}
	if c.RegistryShards <= 0 {
		return invalidValue("WS_REGISTRY_SHARDS", "must be > 0")
	}
	if len(c.CORSAllowedOrigins) == 0 {
		return missingField("WS_CORS_ALLOWED_ORIGINS")
	}
	if c.AdapterChannelPrefix == "" {
		return missingField("WS_ADAPTER_CHANNEL_PREFIX")
	}
	if c.AdapterPubSubBuffer <= 0 {
		return invalidValue("WS_ADAPTER_PUBSUB_BUFFER", "must be > 0")
	}
	return nil
}
