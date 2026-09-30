package config

import (
	"time"
)

// DefaultRoutingConfig is the documented baseline for routing tunables.
// YAML files copy these values; Validate() still rejects out-of-range input.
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
