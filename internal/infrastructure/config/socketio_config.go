package config

import (
	"strings"
	"time"
)

// SocketIOConfig describes everything the Socket.IO server (Engine.IO +
// Socket.IO v4) and its Redis adapter need at startup. Values come from
// env so operators can tune them without a code change.
type SocketIOConfig struct {
	Path              string        `mapstructure:"SOCKETIO_PATH"`
	PingInterval      time.Duration `mapstructure:"SOCKETIO_PING_INTERVAL"`
	PingTimeout       time.Duration `mapstructure:"SOCKETIO_PING_TIMEOUT"`
	MaxHTTPBufferSize int64         `mapstructure:"SOCKETIO_MAX_HTTP_BUFFER_SIZE"`
	WebSocketOnly     bool          `mapstructure:"SOCKETIO_TRANSPORT_WEBSOCKET_ONLY"`

	CORSAllowedOrigins   []string `mapstructure:"SOCKETIO_CORS_ALLOWED_ORIGINS"`
	CORSAllowCredentials bool     `mapstructure:"SOCKETIO_CORS_ALLOW_CREDENTIALS"`

	AdapterChannelPrefix string `mapstructure:"SOCKETIO_ADAPTER_CHANNEL_PREFIX"`

	Lanes SocketLanesConfig
}

// SocketLanesConfig configures the ordered per-socket event lanes.
// Enabled=false keeps the library's original unordered dispatch.
type SocketLanesConfig struct {
	Enabled bool
	// QueueCapacity bounds each lane of each socket.
	QueueCapacity int
	// QueueCapacityOverrides replaces QueueCapacity per lane name
	// (presence, chat, receipt, call, default).
	QueueCapacityOverrides map[string]int
	// EventTimeout is how long a lane waits for one event before moving on.
	EventTimeout time.Duration
	// OverflowDisconnectAfter disconnects a socket after this many
	// consecutive overflows; 0 never disconnects.
	OverflowDisconnectAfter int
	// OnAbandonLimit is what a lane does when it times out while its
	// previously abandoned event is still running: "reject" (default, also
	// for "") rejects that lane's events until it returns, "close" closes
	// the socket.
	OnAbandonLimit string
	// MaxPauseMultiplier × EventTimeout is the longest a "reject" pause may
	// last before the socket is closed; 0 means 3.
	MaxPauseMultiplier int
}

// AllowsAnyOrigin reports whether the CORS list contains "*".
func (c SocketIOConfig) AllowsAnyOrigin() bool {
	for _, o := range c.CORSAllowedOrigins {
		if strings.TrimSpace(o) == "*" {
			return true
		}
	}
	return false
}

// Validate enforces field presence and protocol-level sanity checks
// (PingTimeout < PingInterval is an Engine.IO requirement).
func (c SocketIOConfig) Validate() error {
	if c.Path == "" || !strings.HasPrefix(c.Path, "/") {
		return invalidValue("SOCKETIO_PATH", "must start with '/'")
	}
	if c.PingInterval <= 0 {
		return invalidValue("SOCKETIO_PING_INTERVAL", "must be > 0")
	}
	if c.PingTimeout <= 0 {
		return invalidValue("SOCKETIO_PING_TIMEOUT", "must be > 0")
	}
	if c.PingTimeout >= c.PingInterval {
		return invalidValue("SOCKETIO_PING_TIMEOUT", "must be < SOCKETIO_PING_INTERVAL")
	}
	if c.MaxHTTPBufferSize <= 0 {
		return invalidValue("SOCKETIO_MAX_HTTP_BUFFER_SIZE", "must be > 0")
	}
	if len(c.CORSAllowedOrigins) == 0 {
		return missingField("SOCKETIO_CORS_ALLOWED_ORIGINS")
	}
	if c.AdapterChannelPrefix == "" {
		return missingField("SOCKETIO_ADAPTER_CHANNEL_PREFIX")
	}
	return nil
}
