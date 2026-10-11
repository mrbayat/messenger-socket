package pubsub

import (
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// wireEnvelope is the JSON form of an InboxEnvelope on the transport. Payload
// is embedded as raw JSON under "p". Targets carry the minimal identity
// needed to attribute a destination-side miss. Event is omitted when empty;
// the destination then derives the name from Payload.
type wireEnvelope struct {
	MessageID string          `json:"m"`
	TraceID   string          `json:"t"`
	Event     string          `json:"e,omitempty"`
	Payload   json.RawMessage `json:"p"`
	Targets   []wireTarget    `json:"g"`
}

// wireMeta is wireEnvelope without the payload: what encodeEnvelope hands
// to encoding/json.
type wireMeta struct {
	MessageID string       `json:"m"`
	TraceID   string       `json:"t"`
	Event     string       `json:"e,omitempty"`
	Targets   []wireTarget `json:"g"`
}

type wireTarget struct {
	SocketID string `json:"s"`
	UserID   string `json:"u"`
	DeviceID string `json:"d"`
}

var nullPayload = []byte("null")

// encodeEnvelope marshals the metadata with encoding/json and splices the
// payload in verbatim as the last member, so the payload is neither
// base64-encoded nor rescanned (json.Marshal would validate and compact a
// RawMessage). env.Payload must be valid JSON; the dispatcher validates
// pre-serialized payloads before routing. An empty payload encodes as null.
func encodeEnvelope(env port.InboxEnvelope) ([]byte, error) {
	m := wireMeta{MessageID: env.MessageID, TraceID: env.TraceID, Event: env.Event}
	m.Targets = make([]wireTarget, len(env.Targets))
	for i, tg := range env.Targets {
		m.Targets[i] = wireTarget{SocketID: string(tg.SocketID), UserID: string(tg.UserID), DeviceID: string(tg.DeviceID)}
	}
	meta, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	n := len(meta)
	if n < 2 || meta[0] != '{' || meta[n-1] != '}' {
		return nil, fmt.Errorf("envelope metadata is not a JSON object")
	}
	payload := env.Payload
	if len(payload) == 0 {
		payload = nullPayload
	}
	const key = `"p":`
	out := make([]byte, 0, n+1+len(key)+len(payload))
	out = append(out, meta[:n-1]...) // everything but the closing brace
	if n > 2 {
		out = append(out, ',')
	}
	out = append(out, key...)
	out = append(out, payload...)
	return append(out, '}'), nil
}

func decodeEnvelope(b []byte) (port.InboxEnvelope, error) {
	var w wireEnvelope
	if err := json.Unmarshal(b, &w); err != nil {
		return port.InboxEnvelope{}, err
	}
	env := port.InboxEnvelope{MessageID: w.MessageID, TraceID: w.TraceID, Event: w.Event, Payload: w.Payload}
	env.Targets = make([]port.InboxTarget, len(w.Targets))
	for i, t := range w.Targets {
		env.Targets[i] = port.InboxTarget{
			SocketID: routing.SocketID(t.SocketID),
			UserID:   routing.UserID(t.UserID),
			DeviceID: routing.DeviceID(t.DeviceID),
		}
	}
	return env, nil
}
