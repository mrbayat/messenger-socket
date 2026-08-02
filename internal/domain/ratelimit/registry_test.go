package ratelimit

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewMapRegistryKeepsOnlyValidRules(t *testing.T) {
	valid := Rule{Capacity: 10, RefillPerSec: 1, Cost: 1}
	invalid := Rule{Capacity: 0, RefillPerSec: 0}
	reg := NewMapRegistry(map[string]Rule{
		"good": valid,
		"bad":  invalid,
	}, Rule{})

	r, ok := reg.RuleFor("good")
	assert.True(t, ok)
	assert.Equal(t, valid, r)

	_, ok = reg.RuleFor("bad")
	assert.False(t, ok, "invalid rules must not be retained")
}

func TestMapRegistryRuleForUnlistedWithoutDefault(t *testing.T) {
	reg := NewMapRegistry(map[string]Rule{}, Rule{})
	r, ok := reg.RuleFor("unlisted")
	assert.False(t, ok)
	assert.Equal(t, Rule{}, r)
}

func TestMapRegistryDefaultRuleAppliedToUnlisted(t *testing.T) {
	def := Rule{Capacity: 5, RefillPerSec: 1, Cost: 1}
	explicit := Rule{Capacity: 100, RefillPerSec: 10, Cost: 1}
	reg := NewMapRegistry(map[string]Rule{"explicit": explicit}, def)

	r, ok := reg.RuleFor("explicit")
	assert.True(t, ok)
	assert.Equal(t, explicit, r, "explicit rule takes precedence over default")

	r, ok = reg.RuleFor("anything-else")
	assert.True(t, ok)
	assert.Equal(t, def, r, "unlisted event falls back to the default rule")
}

func TestMapRegistryInvalidDefaultIsIgnored(t *testing.T) {
	reg := NewMapRegistry(map[string]Rule{}, Rule{Capacity: -1})
	_, ok := reg.RuleFor("whatever")
	assert.False(t, ok, "an invalid default must not turn on default-active")
}

func TestMapRegistryNilRulesMap(t *testing.T) {
	reg := NewMapRegistry(nil, Rule{})
	require.NotNil(t, reg)
	_, ok := reg.RuleFor("anything")
	assert.False(t, ok)
}

func TestMapRegistryImplementsRegistry(t *testing.T) {
	var _ Registry = NewMapRegistry(nil, Rule{})
}
