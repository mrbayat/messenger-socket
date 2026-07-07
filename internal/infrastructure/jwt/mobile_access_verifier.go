// Package jwt is the infrastructure adapter that verifies mobile access
// tokens (JWTs) using github.com/golang-jwt/jwt/v5. It implements
// port.AccessTokenVerifier so the application/domain layers never see
// the signing library.
//
// Security posture:
//   - HMAC only (HS256): the keyfunc rejects any non-HMAC signing
//     method, and the parser is pinned to "HS256" via WithValidMethods
//     — together these reject alg=none and RS/ES→HS algorithm-confusion
//     attacks.
//   - Signature + integrity verified against the configured secret.
//   - exp is REQUIRED and validated (WithExpirationRequired); nbf/iat are
//     validated by the library's default claim validator. An
//     already-expired fresh token is rejected.
//   - Required custom claims (userId, deviceId, role) must be present.
//
// The secret comes from JWT_MOBILE_ACCESS_SECRET (see config.JWTConfig);
// it is never hardcoded. An empty secret makes the verifier fail closed
// — every token is rejected — and is warned about at construction.
package jwt

import (
	"context"
	"fmt"

	jwtlib "github.com/golang-jwt/jwt/v5"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/auth"
	"socket-gateway-service/pkg/logger"
)

// signingAlg is the ONLY accepted signing algorithm. Pinning it (rather
// than trusting the token header) is what defeats algorithm-confusion
// and alg=none attacks.
const signingAlg = "HS256"

// MobileAccessVerifier verifies mobile access tokens with a shared HMAC
// secret. Stateless after construction; safe for concurrent use.
type MobileAccessVerifier struct {
	secret []byte
}

// NewMobileAccessVerifier constructs the verifier from the raw secret
// (JWT_MOBILE_ACCESS_SECRET). An empty secret is allowed but logged: the
// verifier then rejects every token (fail-closed) rather than panicking
// at startup, so a misconfigured secret degrades safely.
func NewMobileAccessVerifier(secret string) *MobileAccessVerifier {
	if secret == "" {
		logger.Warn("jwt: JWT_MOBILE_ACCESS_SECRET is empty; all access-token resume attempts will be rejected")
	}
	return &MobileAccessVerifier{secret: []byte(secret)}
}

// mobileAccessClaims is the wire shape of the mobile access token. The
// custom fields sit alongside the standard registered claims (exp, nbf,
// iat, sub, jti) which the library validates.
type mobileAccessClaims struct {
	UserID      string `json:"userId"`
	DeviceID    string `json:"deviceId"`
	Platform    string `json:"platform"`
	Role        string `json:"role"`
	DisplayName string `json:"displayName"`
	jwtlib.RegisteredClaims
}

// Verify implements port.AccessTokenVerifier. Every failure returns an
// error wrapping auth.ErrInvalidToken (errors.Is-matchable) so the
// handler maps it to a single categorical response without leaking the
// specific cause.
func (v *MobileAccessVerifier) Verify(_ context.Context, rawToken string) (auth.AccessTokenClaims, error) {
	// Fail closed on an unconfigured secret — never accept a token we
	// cannot actually verify.
	if len(v.secret) == 0 {
		return auth.AccessTokenClaims{}, fmt.Errorf("%w: verifier secret not configured", auth.ErrInvalidToken)
	}
	if rawToken == "" {
		return auth.AccessTokenClaims{}, fmt.Errorf("%w: empty token", auth.ErrInvalidToken)
	}

	var claims mobileAccessClaims
	_, err := jwtlib.ParseWithClaims(rawToken, &claims,
		func(t *jwtlib.Token) (any, error) {
			// Defence in depth alongside WithValidMethods: reject any
			// non-HMAC method so an attacker cannot swap HS256 for
			// RS256/none and have our secret treated as a public key.
			if _, ok := t.Method.(*jwtlib.SigningMethodHMAC); !ok {
				return nil, fmt.Errorf("%w: unexpected signing method %q", auth.ErrInvalidToken, t.Method.Alg())
			}
			return v.secret, nil
		},
		jwtlib.WithValidMethods([]string{signingAlg}),
		jwtlib.WithExpirationRequired(),
	)
	if err != nil {
		// Wrap the library cause for logs; the category stays stable.
		return auth.AccessTokenClaims{}, fmt.Errorf("%w: %v", auth.ErrInvalidToken, err)
	}

	// Required custom claims. exp presence is already enforced by
	// WithExpirationRequired, but guard the pointer defensively before
	// dereferencing.
	if claims.ExpiresAt == nil {
		return auth.AccessTokenClaims{}, fmt.Errorf("%w: missing exp", auth.ErrInvalidToken)
	}
	if claims.UserID == "" || claims.DeviceID == "" || claims.Role == "" {
		return auth.AccessTokenClaims{}, fmt.Errorf("%w: missing required claim", auth.ErrInvalidToken)
	}

	return auth.AccessTokenClaims{
		UserID:      claims.UserID,
		DeviceID:    claims.DeviceID,
		Platform:    claims.Platform,
		Role:        claims.Role,
		DisplayName: claims.DisplayName,
		ExpiresAt:   claims.ExpiresAt.Time,
	}, nil
}

// Compile-time assertion that MobileAccessVerifier satisfies the port.
var _ port.AccessTokenVerifier = (*MobileAccessVerifier)(nil)
