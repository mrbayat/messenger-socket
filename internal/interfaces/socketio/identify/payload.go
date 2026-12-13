package identify

import (
	"encoding/json"
	"strings"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/validate"
)

// IdentifyPayload is the inbound IDENTIFY body. Every field is
// optional; an empty body is valid.
//
// LastDeviceEventSeq is the client's highest-applied device_seq, so the
// server can detect a missed-event gap and trigger replay. Absent → 0:
// the device is treated as having missed everything and replays from
// the start of the device_events partition (bounded by its 1-year TTL).
//
// AppState is the client's foreground/background signal. Empty
// defaults to foreground via ParseAppState so presence behaviour stays
// backward-compatible.
//
// ChatStatesUpdatedAfterMs is the chatStatesNextUpdatedAfterMs of the
// client's previous IDENTIFY_ACK, not a client clock. Absent → 0 (all
// chats).
//
// GroupVersion is the client's cached user-groups version (TIMEUUID).
// Absent/empty → background group:list always refreshes. When set and
// equal to the server version, the background sync skips ListUserGroups.
//
// A negative seq or token, unknown appState, or non-TIMEUUID
// groupVersion is BAD_REQUEST + disconnect (see parsePayload).
type IdentifyPayload struct {
	LastDeviceEventSeq       int64  `json:"lastDeviceEventSeq"`
	AppState                 string `json:"appState"`
	ChatStatesUpdatedAfterMs int64  `json:"chatStatesUpdatedAfterMs"`
	GroupVersion             string `json:"groupVersion"`
}

// parsePayload decodes and validates the IDENTIFY body. ok=false means
// BAD_REQUEST + disconnect. active is the parsed appState.
func parsePayload(args []any) (p IdentifyPayload, active bool, ok bool) {
	p, ok = decodeIdentifyPayload(args)
	if !ok {
		return p, false, false
	}
	if p.LastDeviceEventSeq < 0 {
		return p, false, false
	}
	if p.ChatStatesUpdatedAfterMs < 0 {
		return p, false, false
	}
	p.GroupVersion = strings.TrimSpace(p.GroupVersion)
	if err := validate.OptionalTIMEUUID("groupVersion", p.GroupVersion); err != nil {
		return p, false, false
	}
	active, ok = socketsession.ParseAppState(p.AppState)
	if !ok {
		return p, false, false
	}
	return p, active, true
}

// decodeIdentifyPayload parses args[0] into IdentifyPayload.
// No payload (no args, nil, empty string or bytes) is NOT a decode
// failure: it returns the zero value + true, so clients that send
// IDENTIFY with no body keep working.
//
// A non-empty args[0] that fails JSON unmarshal IS a decode failure
// (return false).
func decodeIdentifyPayload(args []any) (IdentifyPayload, bool) {
	var p IdentifyPayload
	if len(args) == 0 || args[0] == nil {
		return p, true
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, true
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, true
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}
