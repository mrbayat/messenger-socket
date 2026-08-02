package uuid

import (
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewMessageID_IsValidUUIDv7(t *testing.T) {
	g := NewV7Generator()
	id := g.NewMessageID()

	parsed, err := uuid.Parse(id)
	require.NoError(t, err, "generated id must be a canonical UUID")
	assert.Equal(t, uuid.Version(7), parsed.Version(), "must be UUIDv7")
}

func TestNewMessageID_Unique(t *testing.T) {
	g := NewV7Generator()
	const n = 10000
	seen := make(map[string]struct{}, n)
	for i := 0; i < n; i++ {
		id := g.NewMessageID()
		_, dup := seen[id]
		require.Falsef(t, dup, "duplicate id generated: %s", id)
		seen[id] = struct{}{}
	}
}

func TestNewMessageID_KSortable(t *testing.T) {
	// UUIDv7 embeds a millisecond timestamp prefix, so ids generated in
	// sequence are non-decreasing as strings (allowing for same-ms ties).
	g := NewV7Generator()
	prev := g.NewMessageID()
	for i := 0; i < 1000; i++ {
		cur := g.NewMessageID()
		assert.GreaterOrEqual(t, cur, prev, "UUIDv7 ids are k-sortable")
		prev = cur
	}
}

func TestSiblingGenerators_ProduceValidV7(t *testing.T) {
	g := NewV7Generator()
	for name, id := range map[string]string{
		"NewCallRoomID":         g.NewCallRoomID(),
		"NewBootstrapSessionID": g.NewBootstrapSessionID(),
		"NewTraceID":            g.NewTraceID(),
	} {
		parsed, err := uuid.Parse(id)
		require.NoErrorf(t, err, "%s must produce a valid UUID", name)
		assert.Equalf(t, uuid.Version(7), parsed.Version(), "%s must produce UUIDv7", name)
	}
}
