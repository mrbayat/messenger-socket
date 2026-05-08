package port

import (
	"context"
	"net/http"
)

// Identity is the verified caller produced by an Authenticator. The map
// of attributes is opaque metadata passed through to the connection's
// per-request scratch space (e.g. tenant id, scopes).
type Identity struct {
	UserID     string
	Attributes map[string]string
}

// Authenticator validates credentials present in an incoming HTTP request
// (token in query string, header, cookie, etc.) and returns the
// authenticated identity. Implementations stay behind this port so the
// gateway core never imports a JWT library or auth provider directly.
//
// Phase 4 retains this port for the future authentication middleware that
// will hook into the Socket.IO handshake; it is currently unused.
type Authenticator interface {
	// Authenticate inspects r and returns the identity. ErrUnauthorized is
	// the canonical failure mode; other errors indicate transient backend
	// failures and should be treated as 503 by the caller.
	Authenticate(ctx context.Context, r *http.Request) (Identity, error)
}
