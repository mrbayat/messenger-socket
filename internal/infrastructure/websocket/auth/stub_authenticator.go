// Package auth contains Authenticator implementations. Phase 2 ships only
// a stub that trusts the caller's token; a real JWT verifier lands in a
// later phase behind the same port.
package auth

import (
	"context"
	"net/http"
	"strings"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// StubAuthenticator extracts a token from either the "token" query param
// or an "Authorization: Bearer <token>" header and treats the token value
// as the user id. It is intended only for development and replaces with a
// real verifier in Phase 3+.
type StubAuthenticator struct{}

// NewStubAuthenticator returns a ready-to-use stub.
func NewStubAuthenticator() *StubAuthenticator { return &StubAuthenticator{} }

// Authenticate looks for a token in the request and returns it as the
// UserID. Missing tokens fail with port.ErrUnauthorized so the transport
// layer can map the failure to a clean handshake rejection.
func (StubAuthenticator) Authenticate(_ context.Context, r *http.Request) (port.Identity, error) {
	if tok := strings.TrimSpace(r.URL.Query().Get("token")); tok != "" {
		return port.Identity{UserID: entity.UserID(tok)}, nil
	}
	if h := r.Header.Get("Authorization"); strings.HasPrefix(h, "Bearer ") {
		tok := strings.TrimSpace(strings.TrimPrefix(h, "Bearer "))
		if tok != "" {
			return port.Identity{UserID: entity.UserID(tok)}, nil
		}
	}
	return port.Identity{}, port.ErrUnauthorized
}
