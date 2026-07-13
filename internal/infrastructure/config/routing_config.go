package config

import "time"

// RoutingConfig is the env-driven configuration of the directed-routing
// subsystem. Every tunable is here — nothing hardcoded. Validate() is called
// from Load() so a misconfiguration refuses to boot (fail-fast, loud).
type RoutingConfig struct {
	// NodeID is the stable per-process node id. Empty => derived at boot from
	// hostname + a short random suffix.
	NodeID string `mapstructure:"ROUTING_NODE_ID"`

	// InboxShards (K) is the number of inbox sub-channels per node. Default 4.
	// InboxQueueSize is the shallow per-shard bounded queue depth.
	InboxShards    int `mapstructure:"ROUTING_INBOX_SHARDS"`
	InboxQueueSize int `mapstructure:"ROUTING_INBOX_QUEUE_SIZE"`

	// Liveness / reaper timing.
	LeaseTTL    time.Duration `mapstructure:"ROUTING_LEASE_TTL"`
	LeaseRenew  time.Duration `mapstructure:"ROUTING_LEASE_RENEW"`
	ReapGrace   time.Duration `mapstructure:"ROUTING_REAP_GRACE"`
	ReapScan    time.Duration `mapstructure:"ROUTING_REAP_SCAN"`
	ReapLockTTL time.Duration `mapstructure:"ROUTING_REAP_LOCK_TTL"`

	// Per-session TTL backstop and its refresh cadence.
	ConnTTL           time.Duration `mapstructure:"ROUTING_CONN_TTL"`
	ConnRefreshWindow time.Duration `mapstructure:"ROUTING_CONN_REFRESH_WINDOW"`

	// ExpectedClientHeartbeat is the client HEARTBEAT cadence the deployment
	// runs at; ConnTTL must be comfortably larger so live sessions never
	// expire under normal operation.
	ExpectedClientHeartbeat time.Duration `mapstructure:"ROUTING_EXPECTED_CLIENT_HEARTBEAT"`
	// MinTTLFactor: ConnTTL must be >= MinTTLFactor * max(ConnRefreshWindow,
	// ExpectedClientHeartbeat). Default 2.
	MinTTLFactor int `mapstructure:"ROUTING_MIN_TTL_FACTOR"`

	// Resolution cache (TTL-only; no invalidation).
	ResolveCacheTTL time.Duration `mapstructure:"ROUTING_RESOLVE_CACHE_TTL"`
	ResolveCacheMax int           `mapstructure:"ROUTING_RESOLVE_CACHE_MAX"`

	// Edge dedup (per messageId|socketId).
	DedupTTL time.Duration `mapstructure:"ROUTING_DEDUP_TTL"`
	DedupMax int           `mapstructure:"ROUTING_DEDUP_MAX"`
}

// Validate enforces the timing/sizing invariants. Any violation aborts boot
// with a named, actionable error (reusing the config package's invalidValue).
func (c RoutingConfig) Validate() error {
	if c.InboxShards < 1 {
		return invalidValue("ROUTING_INBOX_SHARDS", "must be >= 1")
	}
	if c.InboxQueueSize < 1 {
		return invalidValue("ROUTING_INBOX_QUEUE_SIZE", "must be >= 1")
	}
	if c.LeaseTTL <= 0 {
		return invalidValue("ROUTING_LEASE_TTL", "must be > 0")
	}
	if c.LeaseRenew <= 0 || c.LeaseRenew > c.LeaseTTL/2 {
		return invalidValue("ROUTING_LEASE_RENEW", "must be > 0 and <= ROUTING_LEASE_TTL/2 (>=2 renewals per TTL)")
	}
	if c.ReapGrace <= 0 {
		return invalidValue("ROUTING_REAP_GRACE", "must be > 0")
	}
	if c.ReapScan <= 0 {
		return invalidValue("ROUTING_REAP_SCAN", "must be > 0")
	}
	if c.ReapLockTTL <= 0 {
		return invalidValue("ROUTING_REAP_LOCK_TTL", "must be > 0")
	}
	if c.ConnRefreshWindow <= 0 {
		return invalidValue("ROUTING_CONN_REFRESH_WINDOW", "must be > 0")
	}
	if c.ExpectedClientHeartbeat <= 0 {
		return invalidValue("ROUTING_EXPECTED_CLIENT_HEARTBEAT", "must be > 0")
	}
	if c.ConnTTL <= c.LeaseTTL {
		return invalidValue("ROUTING_CONN_TTL", "must be > ROUTING_LEASE_TTL (independent backstop)")
	}
	factor := max(c.MinTTLFactor, 2)
	refreshCycle := max(c.ConnRefreshWindow, c.ExpectedClientHeartbeat)
	if c.ConnTTL < time.Duration(factor)*refreshCycle {
		return invalidValue("ROUTING_CONN_TTL",
			"must be >= MinTTLFactor * max(ROUTING_CONN_REFRESH_WINDOW, ROUTING_EXPECTED_CLIENT_HEARTBEAT) so live sessions never expire")
	}
	if c.ResolveCacheTTL <= 0 {
		return invalidValue("ROUTING_RESOLVE_CACHE_TTL", "must be > 0")
	}
	if c.ResolveCacheMax < 1 {
		return invalidValue("ROUTING_RESOLVE_CACHE_MAX", "must be >= 1")
	}
	if c.DedupTTL <= 0 {
		return invalidValue("ROUTING_DEDUP_TTL", "must be > 0")
	}
	if c.DedupMax < 1 {
		return invalidValue("ROUTING_DEDUP_MAX", "must be >= 1")
	}
	return nil
}
