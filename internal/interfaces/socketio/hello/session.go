// TODO(cleanup): part of the temporary HELLO handshake feature; see
// hello.go's package doc for removal instructions.

package hello

import (
	"net/http"

	"github.com/zishang520/socket.io/v2/socket"
)

const (
	// authSessionKey is the key in the handshake auth payload that
	// carries the session identifier. Matches the TypeScript reference
	// implementation's contract exactly. Lowercase "x-session-id"
	// — the leading "x-" is conventional for non-standard
	// application-specific identifiers.
	authSessionKey = "x-session-id"

	// cookieSessionKey is the Cookie name used as the FALLBACK when
	// the auth payload doesn't supply the session id. Matches the
	// TypeScript reference's "sessionId" cookie name exactly.
	cookieSessionKey = "sessionId"

	// cookieHeader is the request header containing serialised cookies.
	// Constant rather than a magic string so the (one) tooling /
	// grep / case-sensitivity question lives in one place.
	cookieHeader = "Cookie"
)

// SessionExtractor pulls a session identifier from a socket
// handshake. Precedence is auth-payload-FIRST, cookie-SECOND. This
// matches the TypeScript reference exactly — DO NOT reverse the
// precedence: a client that sets both must see the auth value win
// (intentional override semantic).
//
// The extractor is intentionally narrow: extraction only, no
// validation, no store lookups. This temporary feature does not
// check whether the session id corresponds to a real session;
// real session validation will live in a permanent package when
// auth lands.
//
// Returns (sessionID, true) when found; ("", false) otherwise.
// Empty strings are NOT treated as found — neither the auth value
// nor the cookie value can be empty.
type SessionExtractor interface {
	Extract(s *socket.Socket) (sessionID string, found bool)
}

// handshakeSessionExtractor is the default SessionExtractor
// implementation. Stateless; one shared package-level instance is
// safe for concurrent use across every connection.
type handshakeSessionExtractor struct{}

// NewSessionExtractor constructs the default extractor. No
// dependencies; the type is stateless. A separate constructor (vs.
// directly using the zero value) keeps construction discoverable
// from the package's public surface in case a future variant needs
// configuration.
func NewSessionExtractor() SessionExtractor {
	return handshakeSessionExtractor{}
}

// Extract implements the auth-then-cookie precedence chain.
//
// Step 1 — handshake auth payload. zishang520/socket.io decodes
// the auth payload to map[string]any. We assert the value at
// "x-session-id" to string defensively (the "ok" form so a
// non-string value from a malformed client is treated as
// not-found rather than panicking).
//
// Step 2 — cookie fallback. The Cookie header is parsed via the
// stdlib's net/http cookie parser. Constructing a throwaway
// http.Request is the canonical trick to reuse the stdlib parser
// without pulling in a third-party cookie library. Both the
// missing-header case and the missing-named-cookie case fall
// through to (_, false) cleanly.
func (handshakeSessionExtractor) Extract(s *socket.Socket) (string, bool) {
	hs := s.Handshake()
	if hs == nil {
		// Defensive: a missing handshake shouldn't happen on a
		// freshly-connected socket but a nil dereference here would
		// cascade into a panicked goroutine inside the connection
		// listener. Treat as not-found and let OnConnect silent-disconnect.
		return "", false
	}

	// Step 1: auth payload first.
	if authMap, ok := hs.Auth.(map[string]any); ok {
		if raw, present := authMap[authSessionKey]; present {
			if str, isString := raw.(string); isString && str != "" {
				return str, true
			}
			// Non-string or empty-string value: defensively treat
			// as not-found and fall through to the cookie fallback.
		}
	}
	// Step 2: cookie fallback. Headers is map[string][]string;
	// http.Header has the same shape so we can use it directly.
	cookieValues, ok := hs.Headers[cookieHeader]
	if !ok || len(cookieValues) == 0 {
		return "", false
	}
	header := http.Header{}
	for _, v := range cookieValues {
		header.Add(cookieHeader, v)
	}
	// Reuse the stdlib's tested cookie parser via a throwaway
	// http.Request — avoids a third-party cookie dependency.
	req := http.Request{Header: header}
	if c, err := req.Cookie(cookieSessionKey); err == nil && c.Value != "" {
		return c.Value, true
	}
	return "", false
}
