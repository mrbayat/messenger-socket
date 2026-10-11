package pubsub

import (
	"encoding/json"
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

func TestEnvelope_EmptyEventEncodesLikeLegacy(t *testing.T) {
	in := sampleEnvelope("")
	b, err := encodeEnvelope(in)
	require.NoError(t, err)

	legacy, err := json.Marshal(legacyWire{
		MessageID: in.MessageID, TraceID: in.TraceID, Payload: in.Payload,
		Targets: []wireTarget{{SocketID: "s1", UserID: "u1", DeviceID: "d1"}, {SocketID: "s2", UserID: "u2"}},
	})
	require.NoError(t, err)
	assert.Equal(t, string(legacy), string(b))
}

// legacyWire is the envelope shape of nodes that predate the "e" key.
type legacyWire struct {
	MessageID string       `json:"m"`
	TraceID   string       `json:"t"`
	Payload   []byte       `json:"p"`
	Targets   []wireTarget `json:"g"`
}

// A frame published by a node that predates the "e" key.
func TestEnvelope_DecodesLegacyFrame(t *testing.T) {
	legacy := []byte(`{"m":"m1","t":"t1","p":"eyJldmVudCI6IkEifQ==","g":[{"s":"s1","u":"u1","d":"d1"}]}`)
	env, err := decodeEnvelope(legacy)
	require.NoError(t, err)
	assert.Equal(t, "", env.Event)
	assert.Equal(t, "m1", env.MessageID)
	assert.Equal(t, `{"event":"A"}`, string(env.Payload))
	require.Len(t, env.Targets, 1)
	assert.Equal(t, "s1", env.Targets[0].SocketID.String())
}

// What a node that predates the "e" key decodes from a new frame: its
// struct has no Event field, and the remaining fields must be intact.
func TestEnvelope_LegacyDecoderIgnoresEvent(t *testing.T) {
	in := sampleEnvelope("DIRECT_MESSAGE_SENT")
	b, err := encodeEnvelope(in)
	require.NoError(t, err)

	var old legacyWire
	require.NoError(t, json.Unmarshal(b, &old))
	assert.Equal(t, in.MessageID, old.MessageID)
	assert.Equal(t, in.TraceID, old.TraceID)
	assert.Equal(t, in.Payload, old.Payload)
	assert.Len(t, old.Targets, 2)
}

func mapKeys(m map[string]json.RawMessage) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
