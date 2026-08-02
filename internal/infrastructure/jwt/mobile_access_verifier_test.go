package jwt

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"testing"
	"time"

	jwtlib "github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/auth"
)

const testSecret = "super-secret-hmac-key-for-tests"

// signHS256 signs claims with the given HMAC secret and HS256.
func signHS256(t *testing.T, claims jwtlib.Claims, secret string) string {
	t.Helper()
	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodHS256, claims)
	s, err := tok.SignedString([]byte(secret))
	require.NoError(t, err)
	return s
}

// validClaims builds a fully-populated, currently-valid claim set.
func validClaims() jwtlib.MapClaims {
	return jwtlib.MapClaims{
		"userId":      "user-123",
		"deviceId":    "device-456",
		"platform":    "Android",
		"role":        "user.mobile",
		"displayName": "Alice",
		"exp":         time.Now().Add(time.Hour).Unix(),
		"iat":         time.Now().Add(-time.Minute).Unix(),
	}
}

func TestVerify_ValidToken(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	raw := signHS256(t, validClaims(), testSecret)

	claims, err := v.Verify(context.Background(), raw)
	require.NoError(t, err)
	assert.Equal(t, "user-123", claims.UserID)
	assert.Equal(t, "device-456", claims.DeviceID)
	assert.Equal(t, "Android", claims.Platform)
	assert.Equal(t, "user.mobile", claims.Role)
	assert.Equal(t, "Alice", claims.DisplayName)
	assert.WithinDuration(t, time.Now().Add(time.Hour), claims.ExpiresAt, 5*time.Second)
}

func TestVerify_EmptySecretFailsClosed(t *testing.T) {
	v := NewMobileAccessVerifier("")
	// Even a token signed with an empty secret must be rejected.
	raw := signHS256(t, validClaims(), "")

	_, err := v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_EmptyTokenRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	_, err := v.Verify(context.Background(), "")
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_WrongSecretRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	raw := signHS256(t, validClaims(), "a-different-secret")

	_, err := v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_ExpiredTokenRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	c := validClaims()
	c["exp"] = time.Now().Add(-time.Hour).Unix()
	raw := signHS256(t, c, testSecret)

	_, err := v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_MissingExpRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	c := validClaims()
	delete(c, "exp")
	raw := signHS256(t, c, testSecret)

	_, err := v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_NotYetValidRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	c := validClaims()
	c["nbf"] = time.Now().Add(time.Hour).Unix()
	raw := signHS256(t, c, testSecret)

	_, err := v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_MissingRequiredClaims(t *testing.T) {
	tests := []struct {
		name   string
		delete string
	}{
		{name: "missing userId", delete: "userId"},
		{name: "missing deviceId", delete: "deviceId"},
		{name: "missing role", delete: "role"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			v := NewMobileAccessVerifier(testSecret)
			c := validClaims()
			delete(c, tc.delete)
			raw := signHS256(t, c, testSecret)

			_, err := v.Verify(context.Background(), raw)
			require.Error(t, err)
			assert.ErrorIs(t, err, auth.ErrInvalidToken)
		})
	}
}

func TestVerify_AlgNoneRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	// alg=none: an attacker strips the signature. The verifier pins HS256
	// via WithValidMethods and rejects non-HMAC methods in the keyfunc.
	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodNone, validClaims())
	raw, err := tok.SignedString(jwtlib.UnsafeAllowNoneSignatureType)
	require.NoError(t, err)

	_, err = v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_RS256AlgorithmConfusionRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)

	// Sign with RS256 using a real RSA key. The HS256 pin + non-HMAC
	// keyfunc guard reject it, defeating the RS→HS confusion attack.
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	tok := jwtlib.NewWithClaims(jwtlib.SigningMethodRS256, validClaims())
	raw, err := tok.SignedString(key)
	require.NoError(t, err)

	_, err = v.Verify(context.Background(), raw)
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestVerify_MalformedTokenRejected(t *testing.T) {
	v := NewMobileAccessVerifier(testSecret)
	_, err := v.Verify(context.Background(), "not.a.valid.jwt")
	require.Error(t, err)
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}
