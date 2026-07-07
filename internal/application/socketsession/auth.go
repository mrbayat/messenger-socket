package socketsession

import (
	"context"
	"time"
)

// AuthValidationResult is the categorical outcome of authenticating a
// socket event.
//
//   - AuthValid:              proceed → run the event handler.
//   - AuthExpiredWithinGrace: the access token is expired but still
//     within the configured grace window → notify the client
//     (auth:access-token:expired) but STILL run the event handler; the
//     socket stays connected.
//   - AuthExpiredOverGrace:   the access token is expired PAST the grace
//     window → notify the client, then disconnect; the handler does NOT
//     run.
//   - AuthDenied:             the stored session is missing or its
//     identity fields are invalid → disconnect; the handler does NOT
//     run.
//   - AuthInfraError:         retained for the middleware switch's
//     exhaustiveness but no longer produced — the auth path is a pure
//     in-memory check with no infrastructure dependency that could fail.
type AuthValidationResult int

const (
	// AuthValid means the socket's stored session passes every identity
	// check and the token is not expired; the event may proceed.
	AuthValid AuthValidationResult = iota

	// AuthDenied means the socket has no stored session OR the stored
	// session fails an identity check (invalid user id / device id /
	// role / platform). Collapses to a silent disconnect at the
	// middleware.
	AuthDenied

	// AuthInfraError is retained only so downstream switch statements
	// stay exhaustive across the enum. The in-memory validator never
	// returns it.
	AuthInfraError

	// AuthExpiredWithinGrace means the token expired but the overdue
	// duration is within (<=) the configured grace period. The client
	// is notified and the event is still processed.
	AuthExpiredWithinGrace

	// AuthExpiredOverGrace means the token expired and the overdue
	// duration exceeds the configured grace period. The client is
	// notified and the socket is then disconnected.
	AuthExpiredOverGrace
)

// SocketAuthValidator is the single decision point for "is this socket
// allowed to run an event right now". The authentication middleware
// orchestrates around it; the validator owns the rules.
//
// Stateless once constructed; safe for concurrent use across every
// connected socket's events.
type SocketAuthValidator interface {
	// Validate checks the socket's stored in-memory session. Returns
	// the categorical outcome and — on any outcome other than
	// AuthDenied/AuthInfraError — the stored session. On the denied
	// outcomes the returned UserSessionData is the zero value.
	Validate(ctx context.Context, socketID string) (UserSessionData, AuthValidationResult)
}

// socketAuthValidator implements SocketAuthValidator over the in-memory
// SocketSessionStore populated at connect time by the connect-auth hook
// (hello.OnConnect). No Redis, no session-id lookup — the session was
// built from the gateway-injected JWT headers and validated at connect.
//
// On every event it re-checks the session's identity fields and applies
// the two-tier access-token expiry policy: within gracePeriod past the
// token's expiry the event is still allowed (the middleware notifies the
// client); past gracePeriod the socket is disconnected.
type socketAuthValidator struct {
	store       SocketSessionStore
	gracePeriod time.Duration
}

// NewSocketAuthValidator wires the validator from the per-socket store
// and the access-token expiry grace period (env-sourced; see
// config.AuthConfig.AccessTokenExpiryGracePeriod).
func NewSocketAuthValidator(store SocketSessionStore, gracePeriod time.Duration) SocketAuthValidator {
	return &socketAuthValidator{store: store, gracePeriod: gracePeriod}
}

// Validate runs the in-memory gate:
//
//  1. A session must be stored for this socket (connect succeeded).
//  2. The stored session's identity fields must be valid.
//  3. Access-token expiry, two-tier:
//     - not expired (now <= expiry)          → AuthValid.
//     - expired, overdue <= gracePeriod      → AuthExpiredWithinGrace.
//     - expired, overdue >  gracePeriod      → AuthExpiredOverGrace.
//
// The exact boundary (overdue == gracePeriod) is treated as WITHIN the
// grace window (still allowed).
func (v *socketAuthValidator) Validate(
	ctx context.Context,
	socketID string,
) (UserSessionData, AuthValidationResult) {
	stored, ok := v.store.Get(socketID)
	if !ok {
		return UserSessionData{}, AuthDenied
	}
	if !stored.HasValidIdentity() {
		return UserSessionData{}, AuthDenied
	}

	// Token-expiry tier. now <= expiry → not expired.
	now := time.Now()
	if !now.After(stored.TokenExpireTime) {
		return stored, AuthValid
	}
	// Expired: measure how far past expiry we are and compare to grace.
	overdue := now.Sub(stored.TokenExpireTime)
	if overdue > v.gracePeriod {
		return stored, AuthExpiredOverGrace
	}
	return stored, AuthExpiredWithinGrace
}
