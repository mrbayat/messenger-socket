package pubsub

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/routing/port"
)

func sampleEnvelope(event string) port.InboxEnvelope {
	return port.InboxEnvelope{
		MessageID: "m1",
		TraceID:   "t1",
		Event:     event,
		Payload:   []byte(`{"event":"DIRECT_MESSAGE_SENT","data":{"x":1}}`),
		Targets: []port.InboxTarget{
			{SocketID: "s1", UserID: "u1", DeviceID: "d1"},
			{SocketID: "s2", UserID: "u2"},
		},
	}
}

func TestEnvelope_RoundTripCarriesEvent(t *testing.T) {
	in := sampleEnvelope("DIRECT_MESSAGE_SENT")
	b, err := encodeEnvelope(in)
	require.NoError(t, err)

	var keys map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(b, &keys))
	assert.JSONEq(t, `"DIRECT_MESSAGE_SENT"`, string(keys["e"]))

	out, err := decodeEnvelope(b)
	require.NoError(t, err)
	assert.Equal(t, in, out)
}

func TestEnvelope_EmptyEventOmitsKey(t *testing.T) {
	b, err := encodeEnvelope(sampleEnvelope(""))
	require.NoError(t, err)

	var keys map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(b, &keys))
	assert.NotContains(t, keys, "e")
	assert.ElementsMatch(t, []string{"m", "t", "p", "g"}, mapKeys(keys))
}

func TestEnvelope_PayloadEmbeddedAsRawJSON(t *testing.T) {
	in := sampleEnvelope("DIRECT_MESSAGE_SENT")
	b, err := encodeEnvelope(in)
	require.NoError(t, err)

	var keys map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(b, &keys))
	assert.Equal(t, string(in.Payload), string(keys["p"]), "verbatim JSON, not a base64 string")
}

// payloadKinds are valid JSON values of every kind the envelope must carry.
var payloadKinds = map[string]string{
	"object":  `{"event":"DIRECT_MESSAGE_SENT","data":{"x":1,"nested":{"a":[1,2,{"b":null}]}}}`,
	"array":   `[1,"two",{"three":3},[4]]`,
	"string":  `"plain"`,
	"number":  `-12.5e3`,
	"true":    `true`,
	"false":   `false`,
	"null":    `null`,
	"persian": `{"event":"DIRECT_MESSAGE_SENT","data":{"text":"سلام دنیا، این یک پیام است ✓ 👋"}}`,
	"escapes": `{"q":"a\"b\\c\n\t\u00e9\u0000\u2028","html":"<b>&</b>"}`,
	"spaced":  "{ \"a\" : [ 1 , 2 ] }\n",
}

func TestEnvelope_PayloadKindsRoundTripVerbatim(t *testing.T) {
	for name, p := range payloadKinds {
		t.Run(name, func(t *testing.T) {
			require.True(t, json.Valid([]byte(p)))
			in := sampleEnvelope("E")
			in.Payload = []byte(p)
			b, err := encodeEnvelope(in)
			require.NoError(t, err)
			require.True(t, json.Valid(b), "%s", b)

			out, err := decodeEnvelope(b)
			require.NoError(t, err)
			// Whitespace around the value is not part of it; inside, bytes are kept.
			assert.Equal(t, strings.TrimSpace(p), string(out.Payload), "payload bytes unchanged")
			in.Payload, out.Payload = nil, nil
			assert.Equal(t, in, out)
		})
	}
}

// The spliced output must mean exactly what encoding/json would produce for
// the same envelope, for every metadata shape.
func TestEnvelope_EquivalentToStandardEncoder(t *testing.T) {
	envs := map[string]port.InboxEnvelope{
		"full":       sampleEnvelope("DIRECT_MESSAGE_SENT"),
		"no event":   sampleEnvelope(""),
		"no targets": {MessageID: "m", TraceID: "t", Payload: []byte(`[1]`)},
		"empty meta": {Payload: []byte(`{}`)},
		"awkward metadata": {
			MessageID: `m"}{,`, TraceID: "ت\n<&>", Event: "رویداد\u2028",
			Payload: []byte(`"x"`),
			Targets: []port.InboxTarget{{SocketID: `s"`, UserID: "کاربر", DeviceID: "}"}},
		},
	}
	for name, env := range envs {
		t.Run(name, func(t *testing.T) {
			got, err := encodeEnvelope(env)
			require.NoError(t, err)
			w := wireEnvelope{MessageID: env.MessageID, TraceID: env.TraceID, Event: env.Event, Payload: env.Payload}
			w.Targets = make([]wireTarget, len(env.Targets))
			for i, tg := range env.Targets {
				w.Targets[i] = wireTarget{SocketID: string(tg.SocketID), UserID: string(tg.UserID), DeviceID: string(tg.DeviceID)}
			}
			want, err := json.Marshal(w)
			require.NoError(t, err)
			assert.JSONEq(t, string(want), string(got))
		})
	}
}

func TestEnvelope_EmptyPayloadEncodesNull(t *testing.T) {
	for _, p := range [][]byte{nil, {}} {
		in := sampleEnvelope("")
		in.Payload = p
		b, err := encodeEnvelope(in)
		require.NoError(t, err)
		var keys map[string]json.RawMessage
		require.NoError(t, json.Unmarshal(b, &keys))
		assert.Equal(t, "null", string(keys["p"]))
	}
}

func mapKeys(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
