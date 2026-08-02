package ratelimit

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestRuleValid(t *testing.T) {
	tests := []struct {
		name string
		rule Rule
		want bool
	}{
		{
			name: "fully_configured_active_rule",
			rule: Rule{Capacity: 10, RefillPerSec: 1, Cost: 1},
			want: true,
		},
		{
			name: "zero_value_is_passthrough",
			rule: Rule{},
			want: false,
		},
		{
			name: "zero_capacity_invalid",
			rule: Rule{Capacity: 0, RefillPerSec: 1, Cost: 1},
			want: false,
		},
		{
			name: "negative_capacity_invalid",
			rule: Rule{Capacity: -1, RefillPerSec: 1, Cost: 1},
			want: false,
		},
		{
			name: "zero_refill_invalid",
			rule: Rule{Capacity: 10, RefillPerSec: 0, Cost: 1},
			want: false,
		},
		{
			name: "negative_refill_invalid",
			rule: Rule{Capacity: 10, RefillPerSec: -0.5, Cost: 1},
			want: false,
		},
		{
			name: "zero_cost_defaults_to_one_still_valid",
			rule: Rule{Capacity: 10, RefillPerSec: 1, Cost: 0},
			want: true,
		},
		{
			name: "negative_cost_defaults_to_one_still_valid",
			rule: Rule{Capacity: 10, RefillPerSec: 1, Cost: -5},
			want: true,
		},
		{
			name: "cost_greater_than_one_valid",
			rule: Rule{Capacity: 10, RefillPerSec: 1, Cost: 3},
			want: true,
		},
		{
			name: "fractional_capacity_and_refill_valid",
			rule: Rule{Capacity: 0.5, RefillPerSec: 0.1, Cost: 1},
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.rule.Valid())
		})
	}
}

func TestRuleEffectiveCost(t *testing.T) {
	tests := []struct {
		name string
		cost int
		want int
	}{
		{name: "zero_defaults_to_one", cost: 0, want: 1},
		{name: "negative_defaults_to_one", cost: -3, want: 1},
		{name: "one_stays_one", cost: 1, want: 1},
		{name: "positive_carried_through", cost: 7, want: 7},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := Rule{Cost: tt.cost}
			assert.Equal(t, tt.want, r.EffectiveCost())
		})
	}
}

func TestRuleForIP(t *testing.T) {
	t.Run("scales_capacity_and_refill_by_multiplier", func(t *testing.T) {
		r := Rule{Capacity: 10, RefillPerSec: 2, Cost: 2, IPMultiplier: 3}
		ip := r.ForIP()
		assert.Equal(t, 30.0, ip.Capacity)
		assert.Equal(t, 6.0, ip.RefillPerSec)
		assert.Equal(t, 2, ip.Cost)
		assert.Equal(t, 3.0, ip.IPMultiplier)
	})

	t.Run("multiplier_below_one_clamped_to_one", func(t *testing.T) {
		r := Rule{Capacity: 10, RefillPerSec: 2, Cost: 1, IPMultiplier: 0.5}
		ip := r.ForIP()
		assert.Equal(t, 10.0, ip.Capacity)
		assert.Equal(t, 2.0, ip.RefillPerSec)
		// IPMultiplier is carried through unchanged even when clamped for scaling.
		assert.Equal(t, 0.5, ip.IPMultiplier)
	})

	t.Run("zero_multiplier_clamped_to_one", func(t *testing.T) {
		r := Rule{Capacity: 8, RefillPerSec: 4, Cost: 1, IPMultiplier: 0}
		ip := r.ForIP()
		assert.Equal(t, 8.0, ip.Capacity)
		assert.Equal(t, 4.0, ip.RefillPerSec)
		assert.Equal(t, 0.0, ip.IPMultiplier)
	})

	t.Run("does_not_mutate_receiver", func(t *testing.T) {
		r := Rule{Capacity: 10, RefillPerSec: 2, Cost: 1, IPMultiplier: 2}
		_ = r.ForIP()
		assert.Equal(t, 10.0, r.Capacity)
		assert.Equal(t, 2.0, r.RefillPerSec)
	})
}

func TestAllow(t *testing.T) {
	d := Allow()
	assert.True(t, d.Allowed)
	assert.Equal(t, int64(0), d.Remaining)
	assert.Equal(t, time.Duration(0), d.RetryAfter)
	assert.Equal(t, LimitedByNone, d.LimitedBy)
}

func TestDeny(t *testing.T) {
	tests := []struct {
		name       string
		by         LimitedBy
		remaining  int64
		retryAfter time.Duration
	}{
		{name: "limited_by_user", by: LimitedByUser, remaining: 0, retryAfter: 250 * time.Millisecond},
		{name: "limited_by_ip", by: LimitedByIP, remaining: 5, retryAfter: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := Deny(tt.by, tt.remaining, tt.retryAfter)
			assert.False(t, d.Allowed)
			assert.Equal(t, tt.remaining, d.Remaining)
			assert.Equal(t, tt.retryAfter, d.RetryAfter)
			assert.Equal(t, tt.by, d.LimitedBy)
		})
	}
}

func TestLimitedByConstants(t *testing.T) {
	assert.Equal(t, LimitedBy(""), LimitedByNone)
	assert.Equal(t, LimitedBy("user"), LimitedByUser)
	assert.Equal(t, LimitedBy("ip"), LimitedByIP)
}
