package presence

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPtrPresenceStatus(t *testing.T) {
	p := PtrPresenceStatus(PresenceStatusOnline)
	require.NotNil(t, p)
	assert.Equal(t, PresenceStatusOnline, *p)

	// Each call returns an independent pointer to a copy.
	p2 := PtrPresenceStatus(PresenceStatusOffline)
	require.NotNil(t, p2)
	assert.Equal(t, PresenceStatusOffline, *p2)
	assert.NotSame(t, p, p2)
	assert.Equal(t, PresenceStatusOnline, *p, "first pointer unaffected by second call")
}

func TestPresenceStatusWireConstants(t *testing.T) {
	assert.Equal(t, PresenceStatus("ONLINE"), PresenceStatusOnline)
	assert.Equal(t, PresenceStatus("OFFLINE"), PresenceStatusOffline)
}
