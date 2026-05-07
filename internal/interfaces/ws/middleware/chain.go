// Package middleware composes the handshake-time middleware that runs
// before the WebSocket upgrade. Per-event middleware is a separate concept
// owned by the event registry.
package middleware

import (
	"net/http"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// HandshakeContext carries values that middlewares accumulate during the
// handshake (notably the authenticated identity) into the upgrade handler.
type HandshakeContext struct {
	Identity port.Identity
}

// Handler is the canonical handshake handler signature. Middlewares may
// short-circuit by writing to w and returning false; only when ok is true
// does the chain continue and the upgrade proceed.
type Handler func(w http.ResponseWriter, r *http.Request, hc *HandshakeContext) (ok bool)

// Middleware wraps a Handler with cross-cutting handshake-time logic
// (authentication, rate limit, header validation, ...).
type Middleware func(Handler) Handler

// Chain composes middlewares in the order given: the first middleware
// runs first. The terminal handler runs after every middleware has
// returned ok=true.
func Chain(terminal Handler, mws ...Middleware) Handler {
	h := terminal
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	return h
}
