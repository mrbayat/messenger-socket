// Package resumeaccesstoken is the application-layer use case for the
// auth:access-token:resume event. A mobile client that received
// auth:access-token:expired refreshes its access token out-of-band and
// sends the NEW token here; the gateway re-validates it and syncs the
// socket session's expiry to the token's exp — resuming the connection
// in place, with no reconnect.
//
// Order of checks (fail closed, cheapest / most-authoritative first):
//
//  1. A session must exist for this socket (connect-time auth ran).
//  2. Authorization: the session must be a MOBILE user (role
//     user.mobile) — resume is mobile-only. This is an explicit
//     role check via socketsession.IsMobile(session.Role).
//  3. Verify the JWT (structure, signature, HS256-only, required
//     claims, exp/nbf) via the AccessTokenVerifier port.
//  4. Ownership: the token's userId AND deviceId must match this
//     socket's session, and the token's role must be user.mobile.
//     Client-supplied data is never trusted — the token must belong to
//     this exact socket.
//  5. On success, atomically update the session's TokenExpireTime to the
//     token's exp.
package resumeaccesstoken

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/auth"
)

// UseCase orchestrates the resume flow. Stateless beyond its injected
// dependencies; safe for concurrent use.
type UseCase struct {
	verifier port.AccessTokenVerifier
	sessions socketsession.SocketSessionStore
}

// NewUseCase wires the use case from the token verifier and the
// per-socket session store.
func NewUseCase(verifier port.AccessTokenVerifier, sessions socketsession.SocketSessionStore) *UseCase {
	return &UseCase{verifier: verifier, sessions: sessions}
}

// Resume runs the full validation + expiry-sync flow for one resume
// event. Returns a categorical domain error on any failure (the handler
// maps it to a socket error response); nil on success.
func (u *UseCase) Resume(ctx context.Context, socketID, rawToken string) error {
	// (1) Session must exist.
	session, ok := u.sessions.Get(socketID)
	if !ok {
		return auth.ErrNoSession
	}

	fmt.Println("resumeaccesstoken session", session)
	// (2) Authorization — mobile-only. Read from the AUTHENTICATED
	// session (built from gateway headers at connect), never the token.
	if !socketsession.IsMobile(session.Role) {
		return auth.ErrNotMobileUser
	}

	// (3) Verify the JWT. On any failure the verifier returns an error
	// wrapping auth.ErrInvalidToken.
	claims, err := u.verifier.Verify(ctx, rawToken)
	if err != nil {
		return err
	}

	// (4) Ownership: the token must belong to THIS socket's session,
	// and it must itself be a mobile token.
	if claims.UserID != session.UserID || claims.DeviceID != session.DeviceID {
		return auth.ErrTokenOwnershipMismatch
	}
	if claims.Role != socketsession.RoleUserMobile {
		return auth.ErrNotMobileUser
	}
	fmt.Println("resumeaccesstoken acccesspted")
	// (5) Sync the session expiry to the fresh token's exp. Atomic +
	// present-only: if the socket disconnected mid-flow the update
	// no-ops and we report no session rather than resurrecting it.
	if !u.sessions.UpdateTokenExpireTime(socketID, claims.ExpiresAt) {
		return auth.ErrNoSession
	}
	return nil
}
