// Package auth holds the domain types for access-token verification —
// the claims a verified token yields and the categorical errors the
// verification / ownership checks can produce. Pure Go: no JWT library,
// no infrastructure imports. The concrete verifier lives in
// internal/infrastructure/jwt and is consumed through the
// port.AccessTokenVerifier interface, keeping the domain independent of
// the signing library.
package auth

import "time"

// AccessTokenClaims is the subset of a verified mobile access-token's
// claims the application needs. It is produced ONLY by a verifier that
// has already checked structure, signature, algorithm, and the standard
// time-based claims (exp/nbf/iat) — so consumers can trust these fields
// without re-validating the token.
//
// The fields mirror the mobile access-token contract:
//
//	{ userId, deviceId, platform, role, displayName, exp, ... }
//
// ExpiresAt is the parsed `exp` claim (absolute time); the resume flow
// syncs the socket session's TokenExpireTime to it.
type AccessTokenClaims struct {
	UserID      string
	DeviceID    string
	Platform    string
	Role        string
	DisplayName string
	ExpiresAt   time.Time
}
