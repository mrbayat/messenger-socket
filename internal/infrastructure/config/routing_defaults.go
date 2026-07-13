package config

import (
	"time"

	"github.com/spf13/viper"
)

// DefaultRoutingConfig is the permanent Viper SetDefault source for
// ROUTING_* (same pattern as RATELIMIT_*). Load() binds envKeys, applies
// these defaults, unmarshals into Config.Routing, then Validate() —
// env overrides always win. Not a temporary cutover stub.
//
// Sources (not arbitrary):
//
//   - InboxShards=4, ResolveCacheTTL=2s, ConnTTL=60s, LeaseTTL=15s,
//     LeaseRenew=5s, ReapGrace=10s, ReapScan=10s:
//     docs/directed-routing-review-round-2.md §4 / §6 / §7
//   - ConnRefreshWindow=5s, ExpectedClientHeartbeat=30s:
//     docs/directed-routing-design.md §3.3 (client HEARTBEAT ~30s;
//     batched TTL flush every 5s)
//   - MinTTLFactor=2: Validate() contract (ConnTTL ≥ 2× heartbeat cycle)
//   - InboxQueueSize=2048: shallow queue (review §6 "shallow queue +
//     drop-and-report"; between design's 8–16k ceiling and a small
//     default — 2k is conservative headroom)
//   - ReapLockTTL=20s, ResolveCacheMax=100k, DedupTTL=30s, DedupMax=1M:
//     Phase 5 unit-test fixture (routing_config_test.validRoutingConfig).
func DefaultRoutingConfig() RoutingConfig {
	return RoutingConfig{
		InboxShards:             4,
		InboxQueueSize:          2048,
		LeaseTTL:                15 * time.Second,
		LeaseRenew:              5 * time.Second,
		ReapGrace:               10 * time.Second,
		ReapScan:                10 * time.Second,
		ReapLockTTL:             20 * time.Second,
		ConnTTL:                 60 * time.Second,
		ConnRefreshWindow:       5 * time.Second,
		ExpectedClientHeartbeat: 30 * time.Second,
		MinTTLFactor:            2,
		ResolveCacheTTL:         2 * time.Second,
		ResolveCacheMax:         100_000,
		DedupTTL:                30 * time.Second,
		DedupMax:                1_000_000,
	}
}

// setRoutingDefaults applies DefaultRoutingConfig() through Viper so unset
// ROUTING_* env vars still produce a Validate()-passing config.
func setRoutingDefaults(v *viper.Viper) {
	d := DefaultRoutingConfig()
	v.SetDefault("ROUTING_NODE_ID", d.NodeID)
	v.SetDefault("ROUTING_INBOX_SHARDS", d.InboxShards)
	v.SetDefault("ROUTING_INBOX_QUEUE_SIZE", d.InboxQueueSize)
	v.SetDefault("ROUTING_LEASE_TTL", d.LeaseTTL.String())
	v.SetDefault("ROUTING_LEASE_RENEW", d.LeaseRenew.String())
	v.SetDefault("ROUTING_REAP_GRACE", d.ReapGrace.String())
	v.SetDefault("ROUTING_REAP_SCAN", d.ReapScan.String())
	v.SetDefault("ROUTING_REAP_LOCK_TTL", d.ReapLockTTL.String())
	v.SetDefault("ROUTING_CONN_TTL", d.ConnTTL.String())
	v.SetDefault("ROUTING_CONN_REFRESH_WINDOW", d.ConnRefreshWindow.String())
	v.SetDefault("ROUTING_EXPECTED_CLIENT_HEARTBEAT", d.ExpectedClientHeartbeat.String())
	v.SetDefault("ROUTING_MIN_TTL_FACTOR", d.MinTTLFactor)
	v.SetDefault("ROUTING_RESOLVE_CACHE_TTL", d.ResolveCacheTTL.String())
	v.SetDefault("ROUTING_RESOLVE_CACHE_MAX", d.ResolveCacheMax)
	v.SetDefault("ROUTING_DEDUP_TTL", d.DedupTTL.String())
	v.SetDefault("ROUTING_DEDUP_MAX", d.DedupMax)
}
