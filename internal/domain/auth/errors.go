package auth

import "errors"

// Categorical errors for the access-token resume flow. Each is a
// sentinel so callers branch with errors.Is; the verifier wraps the
// underlying library error under ErrInvalidToken (via %w) so the cause
// is preserved for logging while the category stays stable for the
// handler's response mapping. None of these strings ever reach the
// client — the handler maps them to the standard socket error envelopes
// (no detail leakage).
var (
	// ErrInvalidToken means the token failed structural, signature,
	// algorithm, required-claim, or time-based (exp/nbf) validation.
	// The single "the token itself is not acceptable" category — the
	// client is never told which specific check failed.
	ErrInvalidToken = errors.New("auth: invalid access token")

	// ErrTokenOwnershipMismatch means the token is validly signed but
	// its userId / deviceId do not match this socket's authenticated
	// session — i.e. the token does not belong to this connection.
	ErrTokenOwnershipMismatch = errors.New("auth: access token does not belong to this session")

	// ErrNotMobileUser means the resume event was used by a non-mobile
	// session, or the token's role is not user.mobile. Resume is
	// restricted to mobile clients.
	ErrNotMobileUser = errors.New("auth: access-token resume is restricted to mobile users")

	// ErrNoSession means the socket has no stored session (it never
	// completed connect-time auth, or it disconnected mid-flow). There
	// is nothing to resume.
	ErrNoSession = errors.New("auth: no session for socket")
)
