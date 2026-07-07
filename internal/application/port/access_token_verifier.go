package port

import (
	"context"

	"socket-gateway-service/internal/domain/auth"
)

// AccessTokenVerifier verifies a raw mobile access token (JWT) and
// returns its trusted claims. It is the application-facing seam over the
// signing library: the concrete implementation
// (infrastructure/jwt.MobileAccessVerifier) checks structure, signature,
// the expected HMAC algorithm (rejecting `none` / algorithm confusion),
// the required claims, and the standard time-based claims (exp/nbf) —
// so callers receive claims they can trust without re-validating.
//
// Contract: on ANY verification failure the implementation returns an
// error that wraps auth.ErrInvalidToken (errors.Is-matchable) and a zero
// AccessTokenClaims. Ownership / authorization checks (userId/deviceId
// match, role) are the CALLER's responsibility — this port only answers
// "is this a valid, untampered mobile access token, and what does it
// claim?".
type AccessTokenVerifier interface {
	Verify(ctx context.Context, rawToken string) (auth.AccessTokenClaims, error)
}
