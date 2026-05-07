package middleware

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// Auth returns a handshake middleware that delegates token verification to
// auth and stashes the resulting identity on hc. On port.ErrUnauthorized
// the middleware writes a 401 and short-circuits the chain; on any other
// error it returns 503 (transient backend failure).
func Auth(authn port.Authenticator) Middleware {
	return func(next Handler) Handler {
		return func(w http.ResponseWriter, r *http.Request, hc *HandshakeContext) bool {
			id, err := authn.Authenticate(r.Context(), r)
			if err != nil {
				switch {
				case errors.Is(err, port.ErrUnauthorized):
					http.Error(w, "unauthorized", http.StatusUnauthorized)
				default:
					http.Error(w, fmt.Sprintf("auth backend: %v", err), http.StatusServiceUnavailable)
				}
				return false
			}
			hc.Identity = id
			return next(w, r, hc)
		}
	}
}
