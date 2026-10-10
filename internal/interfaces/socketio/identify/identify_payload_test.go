package identify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDecodeIdentifyPayload_EmptyBody(t *testing.T) {
	cases := map[string][]any{
		"no args":     {},
		"nil":         {nil},
		"empty str":   {""},
		"empty bytes": {[]byte{}},
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			p, ok := decodeIdentifyPayload(args)
			require.True(t, ok)
			assert.Zero(t, p.ChatStatesUpdatedAfterMs)
		})
	}
}

func TestDecodeIdentifyPayload_ChatStatesToken(t *testing.T) {
	const want = int64(1_760_000_000_000)
	raw := `{"chatStatesUpdatedAfterMs": 1760000000000}`
	cases := map[string]any{
		"map":    map[string]any{"chatStatesUpdatedAfterMs": want},
		"string": raw,
		"bytes":  []byte(raw),
	}
	for name, arg := range cases {
		t.Run(name, func(t *testing.T) {
			p, ok := decodeIdentifyPayload([]any{arg})
			require.True(t, ok)
			assert.Equal(t, want, p.ChatStatesUpdatedAfterMs)
		})
	}
}

func TestDecodeIdentifyPayload_AllFields(t *testing.T) {
	p, ok := decodeIdentifyPayload([]any{`{"lastDeviceEventSeq": 42, "appState": "background", "chatStatesUpdatedAfterMs": 1760000000000}`})
	require.True(t, ok)
	assert.Equal(t, IdentifyPayload{
		LastDeviceEventSeq:       42,
		AppState:                 "background",
		ChatStatesUpdatedAfterMs: 1_760_000_000_000,
	}, p)
}
