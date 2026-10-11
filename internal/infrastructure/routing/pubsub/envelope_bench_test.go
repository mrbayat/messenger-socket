package pubsub

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// base64Wire is the previous envelope shape: []byte payload, which
// encoding/json writes as a base64 string.
type base64Wire struct {
	MessageID string       `json:"m"`
	TraceID   string       `json:"t"`
	Event     string       `json:"e,omitempty"`
	Payload   []byte       `json:"p"`
	Targets   []wireTarget `json:"g"`
}

func encodeBase64(env port.InboxEnvelope) ([]byte, error) {
	w := base64Wire{MessageID: env.MessageID, TraceID: env.TraceID, Event: env.Event, Payload: env.Payload}
	w.Targets = make([]wireTarget, len(env.Targets))
	for i, tg := range env.Targets {
		w.Targets[i] = wireTarget{SocketID: string(tg.SocketID), UserID: string(tg.UserID), DeviceID: string(tg.DeviceID)}
	}
	return json.Marshal(w)
}

// encodeStdRaw is the straightforward RawMessage encoding, for the
// trade-off the spliced encoder avoids.
func encodeStdRaw(env port.InboxEnvelope) ([]byte, error) {
	w := wireEnvelope{MessageID: env.MessageID, TraceID: env.TraceID, Event: env.Event, Payload: env.Payload}
	w.Targets = make([]wireTarget, len(env.Targets))
	for i, tg := range env.Targets {
		w.Targets[i] = wireTarget{SocketID: string(tg.SocketID), UserID: string(tg.UserID), DeviceID: string(tg.DeviceID)}
	}
	return json.Marshal(w)
}

// benchPayload builds a deterministic chat frame of roughly size bytes with
// Persian text.
func benchPayload(tb testing.TB, size int) []byte {
	tb.Helper()
	frame := func(text string) []byte {
		b, err := json.Marshal(map[string]any{"event": "DIRECT_MESSAGE_SENT", "data": map[string]any{
			"messageId": "01J9Z5W4Q8K3V7N2M6B1C0X9YZ", "text": text,
		}})
		require.NoError(tb, err)
		return b
	}
	base := len(frame(""))
	runes := []rune(strings.Repeat("سلام دنیا ", size/10+1))
	text := ""
	for i := range runes { // Persian runes are 2 bytes, spaces 1
		if base+len(string(runes[:i])) >= size {
			text = string(runes[:i])
			break
		}
	}
	return frame(text)
}

var benchSizes = []struct {
	name string
	size int
}{{"100B", 100}, {"2KB", 2 << 10}, {"20KB", 20 << 10}}

func benchEnvelope(tb testing.TB, size int) port.InboxEnvelope {
	env := sampleEnvelope("DIRECT_MESSAGE_SENT")
	env.MessageID = "01J9Z5W4Q8K3V7N2M6B1C0X9YZ"
	env.TraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	env.Payload = benchPayload(tb, size)
	return env
}

func BenchmarkEnvelopeEncode(b *testing.B) {
	encoders := []struct {
		name string
		fn   func(port.InboxEnvelope) ([]byte, error)
	}{{"base64", encodeBase64}, {"stdRaw", encodeStdRaw}, {"spliced", encodeEnvelope}}
	for _, sz := range benchSizes {
		env := benchEnvelope(b, sz.size)
		want, err := decodeBase64(encodeBase64(env))
		require.NoError(b, err)
		for _, enc := range encoders {
			out, err := enc.fn(env)
			require.NoError(b, err)
			got, err := decodeEnvelope(out)
			if enc.name == "base64" {
				got, err = decodeBase64(out, nil)
			}
			require.NoError(b, err)
			require.Equal(b, want, got, "%s envelope differs", enc.name)

			b.Run(enc.name+"/payload="+sz.name, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := enc.fn(env); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(len(env.Payload)), "payload_B")
				b.ReportMetric(float64(len(out)), "envelope_B")
			})
		}
	}
}

func BenchmarkEnvelopeDecode(b *testing.B) {
	for _, sz := range benchSizes {
		env := benchEnvelope(b, sz.size)
		old, err := encodeBase64(env)
		require.NoError(b, err)
		cur, err := encodeEnvelope(env)
		require.NoError(b, err)
		b.Run("base64/payload="+sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := decodeBase64(old, nil); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run("raw/payload="+sz.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, err := decodeEnvelope(cur); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// decodeBase64 is the previous decoder.
func decodeBase64(b []byte, err error) (port.InboxEnvelope, error) {
	if err != nil {
		return port.InboxEnvelope{}, err
	}
	var w base64Wire
	if err := json.Unmarshal(b, &w); err != nil {
		return port.InboxEnvelope{}, err
	}
	env := port.InboxEnvelope{MessageID: w.MessageID, TraceID: w.TraceID, Event: w.Event, Payload: w.Payload}
	env.Targets = make([]port.InboxTarget, len(w.Targets))
	for i, t := range w.Targets {
		env.Targets[i] = port.InboxTarget{SocketID: routing.SocketID(t.SocketID), UserID: routing.UserID(t.UserID), DeviceID: routing.DeviceID(t.DeviceID)}
	}
	return env, nil
}
