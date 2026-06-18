// Package hello implements a TEMPORARY handshake / session-validation
// event. The feature is intentionally isolated so it can be removed
// cleanly: deleting this package directory and removing the single
// hello.OnConnect(...) call from the connection handler (and its
// import line) fully removes the feature. No permanent business
// logic lives here, and no permanent package imports from here
// except the connection handler's post-connect hook.
//
// What the feature does, on every new socket connection:
//
//  1. Extract a session id from handshake auth ("x-session-id" key)
//     with a fallback to the Cookie header ("sessionId" cookie).
//  2. If no session id is found — disconnect the socket silently:
//     no HELLO, no error event, no payload. The client learns
//     nothing about WHY (matching the privacy-preserving pattern
//     used elsewhere in this gateway).
//  3. If a session id is found — emit a HELLO event to that socket
//     carrying { timestamp, nonce, sessionId } with the session id
//     base64-encoded (never raw).
//
// TODO(cleanup): remove this package and its single call site when
// handshake debugging is no longer needed.
package hello

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
)

// EventHello is the wire-level event name emitted to the client.
// Intentionally local to this package — when the feature is removed,
// the constant vanishes with it (instead of polluting the permanent
// event-constants file in internal/domain/event/).
const EventHello = "HELLO"

// HelloPayload is the data emitted with the HELLO event. JSON tags
// are lowerCamelCase to match the cross-platform contract used by
// every other server→client payload in this gateway.
//
// Timestamp is Unix SECONDS (time.Now().Unix()). The spec's "Unix
// timestamp" wording is ambiguous; seconds is the most common
// interpretation and the smallest payload. If the client team
// confirms milliseconds are required, switch to time.Now().UnixMilli()
// — change one line, no other touch points.
//
// SessionID is base64-encoded (RFC 4648 StdEncoding) — the raw
// session value never appears on the wire.
type HelloPayload struct {
	Timestamp int64  `json:"timestamp"`
	Nonce     string `json:"nonce"`
	SessionID string `json:"sessionId"`
}

// defaultExtractor is the package-level SessionExtractor instance,
// imported from the PERMANENT socketsession package. The extractor
// was originally implemented here for the HELLO feature; it was
// lifted to socketsession when IDENTIFY arrived (both temporary
// features share the same extraction logic; lifting prevents
// IDENTIFY from depending on HELLO's removable package).
//
// When this hello/ package is deleted, the lifted extractor stays —
// it is permanent shared infrastructure used by future real auth.
var defaultExtractor socketsession.SessionExtractor = socketsession.NewSessionExtractor()

// OnConnect runs the temporary HELLO handshake for a freshly
// connected socket. This is the ONLY function the permanent
// connection handler should call into this package. The integration
// surface is one line; removing the feature is: delete this package
// directory + delete that line + delete its import.
//
// Behavior:
//
//   - Extract session id (auth → cookie precedence; see SessionExtractor).
//   - Missing → socket.Disconnect(true), return. Silent — no event
//     emitted; the client receives a transport-level disconnect
//     with no payload explaining WHY.
//   - Present → Emit EventHello with a fresh nonce + Unix-seconds
//     timestamp + base64-encoded session id. If that emit fails the
//     transport is already unhealthy, so the socket is disconnected
//     (silent, same as the missing-session path).
//
// Returns nothing so the permanent connection handler doesn't have
// to branch on this temporary feature's outcome. The integration
// stays a single line with no error plumbing — maximising removability.
//
// ctx is reserved for future observability hooks (logging the emit
// failure, etc.); the current body doesn't use it. Accepting it now
// means the future cleanup of observability TODOs doesn't change
// the function's signature.
func OnConnect(_ context.Context, s *socket.Socket) {
	sessionID, found := defaultExtractor.Extract(s)
	if !found {
		// Silent disconnect — no HELLO, no error event, no payload.
		// Disconnect(true) closes the underlying transport (matches
		// Node.js Socket.IO's disconnect(close=true) semantic).
		// TODO(observability): log "hello: no session id; disconnecting"
		// at DEBUG with socket.Id() so the disconnect cause is visible
		// server-side without leaking to the client.
		s.Disconnect(true)
		return
	}
	payload := HelloPayload{
		Timestamp: time.Now().Unix(),
		Nonce:     newNonce(),
		SessionID: EncodeSessionID(sessionID),
	}
	// Match the project's wire contract exactly. Every server→client
	// frame in this gateway goes on the FIXED Socket.IO channel name
	// event.MessageChannel ("message"); the real event type
	// (HELLO here) lives INSIDE the JSON payload's `event` field
	// alongside `status` and `data`. The Emitter port's doc-comment
	// (internal/application/port/emitter_port.go) is the canonical
	// statement of this contract; the wrapped payload here is what
	// response.Success produces for every other handler in the
	// codebase (chatjoin, userpresenceupdate, etc.).
	//
	// Using s.Emit("HELLO", payload) directly would put "HELLO" on
	// the Socket.IO channel and a bare payload on the wire —
	// diverging from every other server→client frame and breaking
	// client-side dispatch that keys on payload.event.
	fmt.Println("hello >>>>>>>>>>>>")
	if err := s.Emit(event.MessageChannel, response.Success(EventHello, payload)); err != nil {
		// Emit failed — the transport is already unhealthy. Disconnect so
		// the socket doesn't linger in a half-open state. Same silent
		// Disconnect(true) used for the missing-session path above.
		// TODO(observability): log emit failure at DEBUG.
		s.Disconnect(true)
	}
}

// newNonce returns a fresh UUID for one HELLO event. UUIDv4 is the
// right choice: the nonce needs uniqueness + unpredictability, not
// time-ordering. uuid.NewString() in google/uuid returns a v4
// canonical string. Called once per OnConnect — every connection
// gets its own nonce; no cross-connection reuse.
func newNonce() string {
	return uuid.NewString()
}
