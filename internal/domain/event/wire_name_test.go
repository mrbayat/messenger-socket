package event

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestNameFromPayload(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		want    string
	}{
		{"event field", `{"event":"CHAT_JOIN_ACK","status":"success","data":{}}`, "CHAT_JOIN_ACK"},
		{"event after data", `{"data":{"event":"INNER"},"event":"OUTER"}`, "OUTER"},
		{"missing event", `{"status":"success"}`, MessageChannel},
		{"empty event", `{"event":""}`, MessageChannel},
		{"malformed", `{"event":"X"`, MessageChannel},
		{"non-object", `"plain"`, MessageChannel},
		{"null", `null`, MessageChannel},
		{"empty input", ``, MessageChannel},
		{"event not a string", `{"event":1}`, MessageChannel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, NameFromPayload([]byte(tc.payload)))
		})
	}
}
