package syncdevicebootstrapbatch

import (
	"encoding/json"
	"fmt"
)

// flexString decodes from a JSON string OR a JSON number, keeping the
// value as its string form ("1" for 1). It marshals as a plain JSON
// string, so the document forwarded to the service always carries the
// normalised string shape whichever shape the client sent. Needed for
// messageType, where GROUP clients send a numeric kind code while
// DIRECT clients send a word.
type flexString string

// UnmarshalJSON implements the string-or-number decode.
func (f *flexString) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err == nil {
		*f = flexString(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err == nil {
		*f = flexString(n.String())
		return nil
	}
	return fmt.Errorf("must be a string or a number, got %s", string(b))
}

// isJSONObject reports whether raw is a JSON object ({...}), without
// decoding it.
func isJSONObject(raw json.RawMessage) bool {
	for _, b := range raw {
		switch b {
		case ' ', '\t', '\n', '\r':
			continue
		case '{':
			return true
		default:
			return false
		}
	}
	return false
}

// isJSONNull reports whether raw is the JSON null literal.
func isJSONNull(raw json.RawMessage) bool {
	i := 0
	for i < len(raw) {
		switch raw[i] {
		case ' ', '\t', '\n', '\r':
			i++
		default:
			return string(raw[i:]) == "null"
		}
	}
	return false
}
