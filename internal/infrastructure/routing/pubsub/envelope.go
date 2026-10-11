package pubsub

import (
	"encoding/json"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// wireEnvelope is the JSON form of an InboxEnvelope on the transport. Payload
// stays opaque bytes (base64 via json). Targets carry the minimal identity
// needed to attribute a destination-side miss.
//
// Event is omitted when empty and ignored by nodes that predate it, so mixed
// versions interoperate during a rolling deploy: a missing "e" makes the
// destination derive the name from Payload as before.
type wireEnvelope struct {
	MessageID string       `json:"m"`
	TraceID   string       `json:"t"`
	Event     string       `json:"e,omitempty"`
	Payload   []byte       `json:"p"`
	Targets   []wireTarget `json:"g"`
}

type wireTarget struct {
	SocketID string `json:"s"`
	UserID   string `json:"u"`
	DeviceID string `json:"d"`
}

func encodeEnvelope(env port.InboxEnvelope) ([]byte, error) {
	w := wireEnvelope{MessageID: env.MessageID, TraceID: env.TraceID, Event: env.Event, Payload: env.Payload}
	w.Targets = make([]wireTarget, len(env.Targets))
	for i, tg := range env.Targets {
		w.Targets[i] = wireTarget{SocketID: string(tg.SocketID), UserID: string(tg.UserID), DeviceID: string(tg.DeviceID)}
	}
	return json.Marshal(w)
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
