package event

import "encoding/json"

// NameFromPayload extracts the logical event name from a serialized
// ResponsePayload-shaped frame ({"event":"..."}). It falls back to
// MessageChannel when the payload is not that shape or the field is empty.
// It decodes the whole payload, so callers should run it at most once per
// message. Does not log or retain message content.
func NameFromPayload(payload []byte) string {
	var head struct {
		Event string `json:"event"`
	}
	if err := json.Unmarshal(payload, &head); err != nil || head.Event == "" {
		return MessageChannel
	}
	return head.Event
}
