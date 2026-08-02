package presence

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPresenceStatusIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   PresenceStatus
		want bool
	}{
		{name: "online", in: PresenceStatusOnline, want: true},
		{name: "offline", in: PresenceStatusOffline, want: true},
		{name: "empty_invalid", in: PresenceStatus(""), want: false},
		{name: "lowercase_invalid", in: PresenceStatus("online"), want: false},
		{name: "unknown_invalid", in: PresenceStatus("AWAY"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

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
