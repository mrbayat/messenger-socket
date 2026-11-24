package config

import "time"

// RateLimitConfig holds the per-event rate limiter's tuning knobs. Like
// IdentifyConfig/AuthConfig it is env-sourced with defaults applied at
// Load time and is NOT part of the hard Config.Validate chain — a
// misconfigured limiter must degrade (or disable), never block startup.
//
// Per-event rule capacities live in code (the composition root's
// provideRateLimitRegistry maps them onto the real event constants) with
// the two headline classes — message SEND and message MUTATE (edit/delete)
// — parameterised here. Additional per-event overrides can be added the
// same way without touching the limiter internals.
type RateLimitConfig struct {
	// Enabled toggles the whole feature. When false the middleware is not
	// installed and the application Service short-circuits to allow.
	Enabled bool `mapstructure:"RATELIMIT_ENABLED"`

	// LeaseBatch (B) is the max whole tokens leased from L2 per L1 miss.
	// 1 = strict per-event L2 check; larger trades a bounded overshoot
	// (≤ B × instances) for fewer round-trips. Default 8.
	LeaseBatch int `mapstructure:"RATELIMIT_LEASE_BATCH"`

	// LeaseTTL is how long an L1 lease stays valid before unused tokens
	// are discarded. Keep short so wasted tokens are tiny. Default 1s.
	LeaseTTL time.Duration `mapstructure:"RATELIMIT_LEASE_TTL"`

	// L2Timeout bounds every Redis lease call so the socket goroutine is
	// never blocked; on timeout the limiter fails open. Default 50ms.
	L2Timeout time.Duration `mapstructure:"RATELIMIT_L2_TIMEOUT"`

	// KeyTTL is the idle PEXPIRE stamped on each L2 bucket key so cold
	// keys evict themselves from Redis. Default 10m.
	KeyTTL time.Duration `mapstructure:"RATELIMIT_KEY_TTL"`

	// L1MaxKeys caps total L1 entries (across shards) to bound memory
	// under millions of distinct users/IPs. Default 1_000_000.
	L1MaxKeys int `mapstructure:"RATELIMIT_L1_MAX_KEYS"`

	// L1SweepInterval is how often the L1 idle sweeper drops expired
	// leases. Default 30s.
	L1SweepInterval time.Duration `mapstructure:"RATELIMIT_L1_SWEEP_INTERVAL"`

	// IPMultiplier scales every per-user rule into its coarser per-IP
	// safety-net (>= 1). Default 3.
	IPMultiplier float64 `mapstructure:"RATELIMIT_IP_MULTIPLIER"`

	// UserIDHeader / RealIPHeader name the gateway-injected handshake
	// headers. Identity is normally read from the connection session
	// (bound at connect); these are the header-extraction fallback.
	UserIDHeader string `mapstructure:"RATELIMIT_USER_ID_HEADER"`
	RealIPHeader string `mapstructure:"RATELIMIT_REAL_IP_HEADER"`

	// RejectOnMissingUser disconnects a socket whose identity is missing
	// rather than limiting an empty key. Default true.
	RejectOnMissingUser bool `mapstructure:"RATELIMIT_REJECT_ON_MISSING_USER"`

	// DenyLogSampleN / FailOpenLogSampleN: log 1 in N denials / fail-opens
	// (<=1 logs every one). Defaults 100 / 20.
	DenyLogSampleN     uint64 `mapstructure:"RATELIMIT_DENY_LOG_SAMPLE_N"`
	FailOpenLogSampleN uint64 `mapstructure:"RATELIMIT_FAIL_OPEN_LOG_SAMPLE_N"`

	// Headline per-event rule parameters (see provideRateLimitRegistry).
	// SEND (DIRECT_MESSAGE_SEND): burst + steady rate. Default 10 / 5.
	SendCapacity     float64 `mapstructure:"RATELIMIT_SEND_CAPACITY"`
	SendRefillPerSec float64 `mapstructure:"RATELIMIT_SEND_REFILL_PER_SEC"`

	// MUTATE (edit + delete/clear syncs, pin, archive): burst + rate.
	// Default 5 / 1. (clear / delete-chat get cost 2 in the registry.)
	MutateCapacity     float64 `mapstructure:"RATELIMIT_MUTATE_CAPACITY"`
	MutateRefillPerSec float64 `mapstructure:"RATELIMIT_MUTATE_REFILL_PER_SEC"`

	// SIGNAL (receipts, typing, presence, heartbeat, bootstrap data-ack):
	// chatty-by-design events — very lenient. Default 30 / 20.
	SignalCapacity     float64 `mapstructure:"RATELIMIT_SIGNAL_CAPACITY"`
	SignalRefillPerSec float64 `mapstructure:"RATELIMIT_SIGNAL_REFILL_PER_SEC"`

	// READ (GET_MY_DEVICES / GET_USER_DEVICES / GET_MY_FULL_DEVICES):
	// cache + gRPC fallback — cost 2. Default 20 / 5.
	ReadCapacity     float64 `mapstructure:"RATELIMIT_READ_CAPACITY"`
	ReadRefillPerSec float64 `mapstructure:"RATELIMIT_READ_REFILL_PER_SEC"`

	// ROOM (chat join/leave, IDENTIFY, DEVICE_SYNC_NEXT, call lifecycle):
	// moderate. Default 10 / 2.
	RoomCapacity     float64 `mapstructure:"RATELIMIT_ROOM_CAPACITY"`
	RoomRefillPerSec float64 `mapstructure:"RATELIMIT_ROOM_REFILL_PER_SEC"`

	// AUTH (auth:access-token:resume): in-band token refresh — MUST keep
	// headroom so a legitimate client is never forced into a refresh loop.
	// Default 5 / 0.5.
	AuthCapacity     float64 `mapstructure:"RATELIMIT_AUTH_CAPACITY"`
	AuthRefillPerSec float64 `mapstructure:"RATELIMIT_AUTH_REFILL_PER_SEC"`

	// BOOTSTRAP (device-bootstrap request/accept/completed): new-device
	// onboarding. Default 30 / 5. (request_bootstrap → cost 2.)
	BootstrapCapacity     float64 `mapstructure:"RATELIMIT_BOOTSTRAP_CAPACITY"`
	BootstrapRefillPerSec float64 `mapstructure:"RATELIMIT_BOOTSTRAP_REFILL_PER_SEC"`

	// BOOTSTRAP_TRANSFER (bootstrap batch transfer + web pull of
	// batches / session-info): frequent during onboarding. Default 200 / 50.
	BootstrapTransferCapacity     float64 `mapstructure:"RATELIMIT_BOOTSTRAP_TRANSFER_CAPACITY"`
	BootstrapTransferRefillPerSec float64 `mapstructure:"RATELIMIT_BOOTSTRAP_TRANSFER_REFILL_PER_SEC"`

	// CALL_INIT (call:start): call-initiation — spam-prone, cost 2.
	// Default 5 / 1.
	CallInitCapacity     float64 `mapstructure:"RATELIMIT_CALL_INIT_CAPACITY"`
	CallInitRefillPerSec float64 `mapstructure:"RATELIMIT_CALL_INIT_REFILL_PER_SEC"`

	// CALL_SIGNAL (mute/produce/consume/get-producers): per-track WebRTC
	// signaling — bursty during setup. Default 30 / 10.
	CallSignalCapacity     float64 `mapstructure:"RATELIMIT_CALL_SIGNAL_CAPACITY"`
	CallSignalRefillPerSec float64 `mapstructure:"RATELIMIT_CALL_SIGNAL_REFILL_PER_SEC"`

	// GROUP_SYNC (group:sync): independent bucket for group catch-up
	// streams — allows 3..5 initial reconnect syncs while throttling floods.
	// Default 6 / 1.
	GroupSyncCapacity     float64 `mapstructure:"RATELIMIT_GROUP_SYNC_CAPACITY"`
	GroupSyncRefillPerSec float64 `mapstructure:"RATELIMIT_GROUP_SYNC_REFILL_PER_SEC"`

	// DefaultCapacity / DefaultRefillPerSec: a catch-all rule applied to
	// every OTHER (unlisted) event. 0 (default) = unlisted events pass
	// through unlimited. Every INBOUND event is explicitly ruled in the
	// registry, so this default only ever applies to unknown events.
	DefaultCapacity     float64 `mapstructure:"RATELIMIT_DEFAULT_CAPACITY"`
	DefaultRefillPerSec float64 `mapstructure:"RATELIMIT_DEFAULT_REFILL_PER_SEC"`
}
