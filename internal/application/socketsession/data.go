// Package socketsession is the permanent home for connection-scoped
// session primitives. It contains the user-session data type, the
// handshake session extractor, the per-socket session store, and the
// Redis-backed session reader.
//
// All four are PERMANENT: today's temporary IDENTIFY feature populates
// them, but real authentication will populate and consume them the
// same way. Nothing in this package is removed when the IDENTIFY
// (or HELLO) features are deleted.
//
// Onion: the store and the reader-interface live here in the
// application layer; the reader's Redis implementation is co-located
// in this package only because it composes the existing port.Cache
// (no third-party Redis driver imports here). Pure infrastructure
// (raw redis client wrapping) would belong under infrastructure/, but
// going through port.Cache keeps this package single-driver-agnostic
// and easy to test.
package socketsession

// UserSessionData is the per-socket session, loaded from the
// "auth:session:{sessionId}" Redis key at connect time and held for
// the lifetime of the connection by the SocketSessionStore.
//
// Field set mirrors the cross-platform contract: the SAME shape the
// auth-issuing service writes into Redis is consumed here. The
// SENSITIVE fields — Roles, IPAddress — MUST NEVER appear in any
// server→client payload. The wire-bound view (e.g., IDENTIFY_ACK)
// carries only UserID; the rest is server-internal state.
//
// JSON tags are lowerCamelCase to match the Redis-stored shape; the
// SocketSessionStore itself doesn't marshal — the JSON tags are only
// used when the SessionReader unmarshals the Redis blob. Extra
// fields on the Redis blob (e.g., key-pair material written by the
// auth service for other consumers) are ignored at unmarshal time
// per Go's default JSON decoder behavior.
//
// Roles is a JSON array on the wire (the auth service writes
// `"roles": ["admin", "user", ...]`) — typed as []string here so
// the unmarshal succeeds. An empty / missing array decodes as a
// nil slice; callers that iterate it handle that case naturally.
type UserSessionData struct {
	SessionID   string   `json:"sessionId"`
	UserID      string   `json:"userId"`
	DeviceID    string   `json:"deviceId"`
	Roles       []string `json:"roles"`
	IPAddress   string   `json:"ipAddress"`
	Platform    string   `json:"platform"`
	DisplayName string   `json:"displayName"`
}
