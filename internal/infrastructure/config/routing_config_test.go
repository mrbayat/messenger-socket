package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDefaultRoutingConfig_PassesValidate(t *testing.T) {
	require.NoError(t, DefaultRoutingConfig().Validate())
}

func TestRoutingConfig_Validate_Invalid(t *testing.T) {
	// Each case starts from the valid default and breaks exactly one
	// invariant, so the failing rule is unambiguous.
	tests := []struct {
		name   string
		mutate func(*RoutingConfig)
	}{
		{"inbox shards < 1", func(c *RoutingConfig) { c.InboxShards = 0 }},
		{"inbox queue size < 1", func(c *RoutingConfig) { c.InboxQueueSize = 0 }},
		{"lease ttl <= 0", func(c *RoutingConfig) { c.LeaseTTL = 0 }},
		{"lease renew <= 0", func(c *RoutingConfig) { c.LeaseRenew = 0 }},
		{"lease renew > ttl/2", func(c *RoutingConfig) { c.LeaseRenew = c.LeaseTTL }},
		{"reap grace <= 0", func(c *RoutingConfig) { c.ReapGrace = 0 }},
		{"reap scan <= 0", func(c *RoutingConfig) { c.ReapScan = 0 }},
		{"reap lock ttl <= 0", func(c *RoutingConfig) { c.ReapLockTTL = 0 }},
		{"conn refresh window <= 0", func(c *RoutingConfig) { c.ConnRefreshWindow = 0 }},
		{"expected heartbeat <= 0", func(c *RoutingConfig) { c.ExpectedClientHeartbeat = 0 }},
		{"conn ttl <= lease ttl", func(c *RoutingConfig) { c.ConnTTL = c.LeaseTTL }},
		{"conn ttl below min factor", func(c *RoutingConfig) {
			// ConnTTL > LeaseTTL but < factor * refreshCycle.
			c.LeaseTTL = 2 * time.Second
			c.LeaseRenew = time.Second
			c.ExpectedClientHeartbeat = 30 * time.Second
			c.ConnRefreshWindow = 5 * time.Second
			c.MinTTLFactor = 2
			c.ConnTTL = 10 * time.Second // < 2*30s
		}},
		{"resolve cache ttl <= 0", func(c *RoutingConfig) { c.ResolveCacheTTL = 0 }},
		{"resolve cache max < 1", func(c *RoutingConfig) { c.ResolveCacheMax = 0 }},
		{"dedup ttl <= 0", func(c *RoutingConfig) { c.DedupTTL = 0 }},
		{"dedup max < 1", func(c *RoutingConfig) { c.DedupMax = 0 }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			c := DefaultRoutingConfig()
			tc.mutate(&c)
			err := c.Validate()
			require.Error(t, err)
			assert.ErrorIs(t, err, ErrInvalidValue)
		})
	}
}

func TestRoutingConfig_Validate_MinTTLFactorFloorsAtTwo(t *testing.T) {
	// A configured MinTTLFactor < 2 is floored to 2 by the validator, so a
	// ConnTTL that satisfies 2× the refresh cycle passes even when the
	// configured factor is smaller.
	c := DefaultRoutingConfig()
	c.MinTTLFactor = 0
	require.NoError(t, c.Validate())

	// With a factor of 1 configured, the effective factor is still 2; a
	// ConnTTL just under 2× the heartbeat must fail.
	c = DefaultRoutingConfig()
	c.MinTTLFactor = 1
	c.ExpectedClientHeartbeat = 30 * time.Second
	c.ConnRefreshWindow = 5 * time.Second
	c.ConnTTL = 59 * time.Second // < 2*30s = 60s
	c.LeaseTTL = 15 * time.Second
	c.LeaseRenew = 5 * time.Second
	assert.Error(t, c.Validate())
}
