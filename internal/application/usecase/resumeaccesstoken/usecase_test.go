package resumeaccesstoken

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/auth"
)

// stubVerifier returns configured claims / error.
type stubVerifier struct {
	claims auth.AccessTokenClaims
	err    error
	calls  int
}

func (v *stubVerifier) Verify(_ context.Context, _ string) (auth.AccessTokenClaims, error) {
	v.calls++
	return v.claims, v.err
}

const (
	testSocketID = "sock-1"
	testUserID   = "user-1"
	testDeviceID = "device-1"
)

func mobileSession() socketsession.UserSessionData {
	return socketsession.UserSessionData{
		UserID: testUserID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		Platform: socketsession.PlatformAndroid, TokenExpireTime: time.Unix(1000, 0),
	}
}

func validClaims() auth.AccessTokenClaims {
	return auth.AccessTokenClaims{
		UserID: testUserID, DeviceID: testDeviceID, Role: socketsession.RoleUserMobile,
		ExpiresAt: time.Unix(9999, 0),
	}
}

func TestResume_NoSession(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	uc := NewUseCase(&stubVerifier{}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrNoSession)
}

func TestResume_NonMobileSessionDenied(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	s := mobileSession()
	s.Role = socketsession.RoleUserWeb
	sessions.Set(testSocketID, s)
	verifier := &stubVerifier{claims: validClaims()}
	uc := NewUseCase(verifier, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrNotMobileUser)
	assert.Equal(t, 0, verifier.calls, "verify not reached for a non-mobile session")
}

func TestResume_VerifyErrorPropagates(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, mobileSession())
	wrapped := fmt.Errorf("bad token: %w", auth.ErrInvalidToken)
	uc := NewUseCase(&stubVerifier{err: wrapped}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrInvalidToken)
}

func TestResume_OwnershipMismatchUserID(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, mobileSession())
	claims := validClaims()
	claims.UserID = "someone-else"
	uc := NewUseCase(&stubVerifier{claims: claims}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrTokenOwnershipMismatch)
}

func TestResume_OwnershipMismatchDeviceID(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, mobileSession())
	claims := validClaims()
	claims.DeviceID = "other-device"
	uc := NewUseCase(&stubVerifier{claims: claims}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrTokenOwnershipMismatch)
}

func TestResume_TokenRoleNotMobile(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, mobileSession())
	claims := validClaims()
	claims.Role = socketsession.RoleUserWeb
	uc := NewUseCase(&stubVerifier{claims: claims}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrNotMobileUser)
}

func TestResume_SuccessSyncsExpiry(t *testing.T) {
	sessions := socketsession.NewSocketSessionStore()
	sessions.Set(testSocketID, mobileSession())
	claims := validClaims()
	uc := NewUseCase(&stubVerifier{claims: claims}, sessions)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	require.NoError(t, err)

	got, ok := sessions.Get(testSocketID)
	require.True(t, ok)
	assert.Equal(t, claims.ExpiresAt, got.TokenExpireTime, "session expiry synced to token exp")
}

// raceStore forces the disconnect-mid-flow race: Get returns a valid session
// but UpdateTokenExpireTime reports the entry is gone.
type raceStore struct {
	session socketsession.UserSessionData
}

func (r *raceStore) Set(string, socketsession.UserSessionData) {}
func (r *raceStore) Get(string) (socketsession.UserSessionData, bool) {
	return r.session, true
}
func (r *raceStore) Delete(string)                                {}
func (r *raceStore) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (r *raceStore) SetActive(string, bool) (bool, bool)          { return false, false }

func TestResume_UpdateRacesDisconnect(t *testing.T) {
	store := &raceStore{session: mobileSession()}
	uc := NewUseCase(&stubVerifier{claims: validClaims()}, store)

	err := uc.Resume(context.Background(), testSocketID, "raw")
	assert.ErrorIs(t, err, auth.ErrNoSession, "a disconnect between Get and Update reports no session")
}
