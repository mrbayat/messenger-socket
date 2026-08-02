package socketsession

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// validSession returns an identity-valid session whose token expires at
// the given time.
func validSession(t *testing.T, expiry time.Time) UserSessionData {
	t.Helper()
	return UserSessionData{
		UserID:          newUUIDv7(t),
		DeviceID:        "device-1",
		Role:            RoleUserMobile,
		Platform:        PlatformAndroid,
		DisplayName:     "Alice",
		RealIP:          "1.2.3.4",
		TokenExpireTime: expiry,
	}
}

func TestValidate_NoSessionDenied(t *testing.T) {
	store := NewSocketSessionStore()
	v := NewSocketAuthValidator(store, time.Minute)

	sess, res := v.Validate(context.Background(), "unknown-socket")
	assert.Equal(t, AuthDenied, res)
	assert.Equal(t, UserSessionData{}, sess)
}

func TestValidate_InvalidIdentityDenied(t *testing.T) {
	store := NewSocketSessionStore()
	// Store a session with a broken identity (bad role).
	bad := validSession(t, time.Now().Add(time.Hour))
	bad.Role = "root"
	store.Set("sock1", bad)

	v := NewSocketAuthValidator(store, time.Minute)
	sess, res := v.Validate(context.Background(), "sock1")
	assert.Equal(t, AuthDenied, res)
	assert.Equal(t, UserSessionData{}, sess, "denied outcome returns zero-value session")
}

func TestValidate_NotExpiredValid(t *testing.T) {
	store := NewSocketSessionStore()
	sess := validSession(t, time.Now().Add(time.Hour))
	store.Set("sock1", sess)

	v := NewSocketAuthValidator(store, time.Minute)
	got, res := v.Validate(context.Background(), "sock1")
	assert.Equal(t, AuthValid, res)
	assert.Equal(t, sess, got)
}

func TestValidate_ExpiredWithinGrace(t *testing.T) {
	store := NewSocketSessionStore()
	// Expired 10s ago, grace is 1 minute → within grace.
	sess := validSession(t, time.Now().Add(-10*time.Second))
	store.Set("sock1", sess)

	v := NewSocketAuthValidator(store, time.Minute)
	got, res := v.Validate(context.Background(), "sock1")
	assert.Equal(t, AuthExpiredWithinGrace, res)
	assert.Equal(t, sess, got, "within-grace still returns the session")
}

func TestValidate_ExpiredOverGrace(t *testing.T) {
	store := NewSocketSessionStore()
	// Expired 2 minutes ago, grace is 1 minute → over grace.
	sess := validSession(t, time.Now().Add(-2*time.Minute))
	store.Set("sock1", sess)

	v := NewSocketAuthValidator(store, time.Minute)
	got, res := v.Validate(context.Background(), "sock1")
	assert.Equal(t, AuthExpiredOverGrace, res)
	assert.Equal(t, sess, got, "over-grace still returns the session for the disconnect notice")
}

func TestValidate_ZeroGraceExpiredIsOverGrace(t *testing.T) {
	store := NewSocketSessionStore()
	// Any positive overdue with a zero grace window is over grace.
	sess := validSession(t, time.Now().Add(-time.Second))
	store.Set("sock1", sess)

	v := NewSocketAuthValidator(store, 0)
	_, res := v.Validate(context.Background(), "sock1")
	assert.Equal(t, AuthExpiredOverGrace, res)
}

func TestNewSocketAuthValidator_ReturnsUsableValidator(t *testing.T) {
	v := NewSocketAuthValidator(NewSocketSessionStore(), time.Minute)
	require.NotNil(t, v)
}
