package identify

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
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

func TestParsePayload(t *testing.T) {
	cases := []struct {
		name       string
		args       []any
		wantOK     bool
		wantActive bool
		want       IdentifyPayload
	}{
		{name: "no args", args: []any{}, wantOK: true, wantActive: true},
		{
			name:   "background",
			args:   []any{`{"appState":"` + socketsession.AppStateBackground + `"}`},
			wantOK: true,
			want:   IdentifyPayload{AppState: socketsession.AppStateBackground},
		},
		{name: "negative seq", args: []any{`{"lastDeviceEventSeq":-1}`}},
		{name: "negative chat-states token", args: []any{`{"chatStatesUpdatedAfterMs":-1}`}},
		{name: "unknown appState", args: []any{`{"appState":"nope"}`}},
		{name: "malformed JSON", args: []any{`{"lastDeviceEventSeq":`}},
		{
			name:       "all fields",
			args:       []any{`{"lastDeviceEventSeq":42,"appState":"` + socketsession.AppStateForeground + `","chatStatesUpdatedAfterMs":1760000000000}`},
			wantOK:     true,
			wantActive: true,
			want: IdentifyPayload{
				LastDeviceEventSeq:       42,
				AppState:                 socketsession.AppStateForeground,
				ChatStatesUpdatedAfterMs: 1_760_000_000_000,
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, active, ok := parsePayload(tc.args)
			require.Equal(t, tc.wantOK, ok)
			if !tc.wantOK {
				return
			}
			assert.Equal(t, tc.wantActive, active)
			assert.Equal(t, tc.want, p)
		})
	}
}
