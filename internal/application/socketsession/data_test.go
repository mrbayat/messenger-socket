package socketsession

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newUUIDv7 returns a fresh, valid UUIDv7 string for identity fields.
func newUUIDv7(t *testing.T) string {
	t.Helper()
	id, err := uuid.NewV7()
	require.NoError(t, err)
	return id.String()
}

func TestIsMobile(t *testing.T) {
	assert.True(t, IsMobile(RoleUserMobile))
	assert.False(t, IsMobile(RoleUserWeb))
	assert.False(t, IsMobile(""))
	assert.False(t, IsMobile("admin"))
}

func TestParseAppState(t *testing.T) {
	tests := []struct {
		in         string
		wantActive bool
		wantOK     bool
	}{
		{in: "", wantActive: true, wantOK: true},
		{in: "foreground", wantActive: true, wantOK: true},
		{in: "background", wantActive: false, wantOK: true},
		{in: "  foreground  ", wantActive: true, wantOK: true},
		{in: "idle", wantOK: false},
		{in: "Foreground", wantOK: false},
	}
	for _, tt := range tests {
		active, ok := ParseAppState(tt.in)
		assert.Equal(t, tt.wantOK, ok, "in=%q", tt.in)
		if tt.wantOK {
			assert.Equal(t, tt.wantActive, active, "in=%q", tt.in)
		}
	}
}

func TestHasValidIdentity(t *testing.T) {
	valid := UserSessionData{
		UserID:   newUUIDv7(t),
		DeviceID: "d1",
		Role:     RoleUserMobile,
		Platform: PlatformAndroid,
	}
	assert.True(t, valid.HasValidIdentity())

	tests := []struct {
		name   string
		mutate func(*UserSessionData)
	}{
		{"empty userID", func(d *UserSessionData) { d.UserID = "" }},
		{"non-uuid userID", func(d *UserSessionData) { d.UserID = "not-a-uuid" }},
		{"uuid v4 userID", func(d *UserSessionData) { d.UserID = uuid.NewString() }}, // v4, not v7
		{"uppercase userID", func(d *UserSessionData) { d.UserID = strings.ToUpper(d.UserID) }},
		{"urn userID", func(d *UserSessionData) { d.UserID = "urn:uuid:" + d.UserID }},
		{"braced userID", func(d *UserSessionData) { d.UserID = "{" + d.UserID + "}" }},
		{"empty deviceID", func(d *UserSessionData) { d.DeviceID = "" }},
		{"invalid role", func(d *UserSessionData) { d.Role = "root" }},
		{"invalid platform", func(d *UserSessionData) { d.Platform = "iOS" }},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			d := valid
			tc.mutate(&d)
			assert.False(t, d.HasValidIdentity())
		})
	}
}

func TestHasValidIdentity_AcceptsWebPlatformAndRole(t *testing.T) {
	d := UserSessionData{
		UserID:   newUUIDv7(t),
		DeviceID: "d1",
		Role:     RoleUserWeb,
		Platform: PlatformWeb,
	}
	assert.True(t, d.HasValidIdentity())
}

func headersFor(userID string, expire string) http.Header {
	h := http.Header{}
	h.Set(HeaderUserID, userID)
	h.Set(HeaderDeviceID, "device-1")
	h.Set(HeaderUserRole, RoleUserMobile)
	h.Set(HeaderPlatformID, PlatformAndroid)
	h.Set(HeaderUserDisplayName, "Alice")
	h.Set(HeaderRealIP, "1.2.3.4")
	h.Set(HeaderTokenExpireTime, expire)
	return h
}

func TestBuildSessionFromHeaders_Valid(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	expUnix := now.Add(time.Hour).Unix()
	userID := newUUIDv7(t)
	h := headersFor(userID, strconv.FormatInt(expUnix, 10))

	sess, ok := BuildSessionFromHeaders(h, now)
	require.True(t, ok)
	assert.Equal(t, userID, sess.UserID)
	assert.Equal(t, "device-1", sess.DeviceID)
	assert.Equal(t, RoleUserMobile, sess.Role)
	assert.Equal(t, PlatformAndroid, sess.Platform)
	assert.Equal(t, "Alice", sess.DisplayName)
	assert.Equal(t, "1.2.3.4", sess.RealIP)
	assert.Equal(t, time.Unix(expUnix, 0), sess.TokenExpireTime)
}

func TestBuildSessionFromHeaders_CaseInsensitiveHeaderNames(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	userID := newUUIDv7(t)
	h := http.Header{}
	// Non-canonical casing must still resolve via http.Header.Get.
	h.Set("x-user-id", userID)
	h.Set("x-device-id", "device-1")
	h.Set("x-user-role", RoleUserWeb)
	h.Set("x-platform-id", PlatformWeb)
	h.Set("x-user-display-name", "Bob")
	h.Set("x-real-ip", "9.9.9.9")
	h.Set("x-token-expire-time", strconv.FormatInt(now.Add(time.Hour).Unix(), 10))

	sess, ok := BuildSessionFromHeaders(h, now)
	require.True(t, ok)
	assert.Equal(t, "Bob", sess.DisplayName)
}

func TestBuildSessionFromHeaders_Invalid(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	validExp := strconv.FormatInt(now.Add(time.Hour).Unix(), 10)
	validUUID := newUUIDv7(t)

	tests := []struct {
		name   string
		mutate func(http.Header)
	}{
		{"missing userID", func(h http.Header) { h.Del(HeaderUserID) }},
		{"invalid userID", func(h http.Header) { h.Set(HeaderUserID, "bad") }},
		{"uppercase userID", func(h http.Header) { h.Set(HeaderUserID, strings.ToUpper(validUUID)) }},
		{"urn userID", func(h http.Header) { h.Set(HeaderUserID, "urn:uuid:"+validUUID) }},
		{"missing deviceID", func(h http.Header) { h.Del(HeaderDeviceID) }},
		{"invalid role", func(h http.Header) { h.Set(HeaderUserRole, "root") }},
		{"invalid platform", func(h http.Header) { h.Set(HeaderPlatformID, "iOS") }},
		{"missing displayName", func(h http.Header) { h.Del(HeaderUserDisplayName) }},
		{"missing realIP", func(h http.Header) { h.Del(HeaderRealIP) }},
		{"missing expiry", func(h http.Header) { h.Del(HeaderTokenExpireTime) }},
		{"unparseable expiry", func(h http.Header) { h.Set(HeaderTokenExpireTime, "soon") }},
		{"already expired", func(h http.Header) {
			h.Set(HeaderTokenExpireTime, strconv.FormatInt(now.Add(-time.Hour).Unix(), 10))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			h := headersFor(validUUID, validExp)
			tc.mutate(h)
			_, ok := BuildSessionFromHeaders(h, now)
			assert.False(t, ok)
		})
	}
}

func TestParseTokenExpire(t *testing.T) {
	tests := []struct {
		name string
		raw  string
		want time.Time
		ok   bool
	}{
		{"empty", "", time.Time{}, false},
		{"whitespace", "   ", time.Time{}, false},
		{"seconds epoch", "1700000000", time.Unix(1700000000, 0), true},
		{"millis epoch", "1700000000000", time.UnixMilli(1700000000000), true},
		{"rfc3339", "2023-11-14T22:13:20Z", mustParseRFC3339(t, "2023-11-14T22:13:20Z"), true},
		{"garbage", "not-a-time", time.Time{}, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := parseTokenExpire(tc.raw)
			assert.Equal(t, tc.ok, ok)
			if tc.ok {
				assert.True(t, got.Equal(tc.want), "want %v got %v", tc.want, got)
			}
		})
	}
}

func TestParseTokenExpire_MillisThreshold(t *testing.T) {
	// Exactly 1e12 is treated as milliseconds.
	got, ok := parseTokenExpire("1000000000000")
	require.True(t, ok)
	assert.True(t, got.Equal(time.UnixMilli(1_000_000_000_000)))

	// Just below the threshold is treated as seconds.
	got, ok = parseTokenExpire("999999999999")
	require.True(t, ok)
	assert.True(t, got.Equal(time.Unix(999_999_999_999, 0)))
}

func mustParseRFC3339(t *testing.T, s string) time.Time {
	t.Helper()
	tm, err := time.Parse(time.RFC3339, s)
	require.NoError(t, err)
	return tm
}
