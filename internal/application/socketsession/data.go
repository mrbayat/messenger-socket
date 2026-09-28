// Package socketsession is the permanent home for connection-scoped
// session primitives. It contains the user-session data type, the
// per-socket session store, and the JWT-header session builder /
// validators.
//
// Authentication model: the upstream APISIX gateway verifies the JWT
// access token and injects the claims as handshake headers. This
// service does NOT validate JWTs — it consumes the injected headers,
// builds an in-memory UserSessionData at connect time, holds it in the
// SocketSessionStore for the connection's lifetime, and re-validates
// the stored session on every inbound event. There is no sessionId and
// no Redis read on the auth path.
package socketsession

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Gateway-injected handshake header names (canonical MIME form). The
// APISIX gateway writes the verified JWT claims into these headers; the
// header extractor reads them via http.Header.Get (case-insensitive).
const (
	HeaderUserID          = "X-User-Id"
	HeaderDeviceID        = "X-Device-Id"
	HeaderUserRole        = "X-User-Role"
	HeaderPlatformID      = "X-Platform-Id"
	HeaderUserDisplayName = "X-User-Display-Name"
	HeaderRealIP          = "X-Real-Ip"
	HeaderTokenExpireTime = "X-Token-Expire-Time"
)

// Role values injected by the gateway. RoleUserMobile / RoleUserWeb are
// the only two accepted roles for a connecting client.
const (
	RoleUserMobile = "user.mobile"
	RoleUserWeb    = "user.web"
)

// Platform values injected by the gateway. Exactly one of the two.
const (
	PlatformAndroid = "Android"
	PlatformWeb     = "Web"
)

// Client-reported app lifecycle states. Carried on IDENTIFY and
// app:state as the optional `appState` field (empty → foreground).
// Presence (device-online / device-heartbeat / device-offline) is
// gated on Active, which is derived from these values — a background
// socket stays connected for delivery but is NOT shown as online.
const (
	AppStateForeground = "foreground"
	AppStateBackground = "background"
)

// UserSessionData is the per-socket session, built from the
// gateway-injected handshake headers at connect time and held for the
// lifetime of the connection by the SocketSessionStore.
//
// The SENSITIVE fields — Role, RealIP — MUST NEVER appear in any
// server→client payload. The wire-bound view (e.g., IDENTIFY_ACK)
// carries only UserID; the rest is server-internal state.
//
// TokenExpireTime is the parsed access-token expiry (from
// X-Token-Expire-Time). The per-event guard rejects a socket whose
// token has expired since connect.
//
// Active is the presence-visibility flag. False at connect (zero
// value); IDENTIFY / app:state set it from the client's app state.
// HEARTBEAT always refreshes routing TTL, but only publishes a
// presence heartbeat while Active is true.
type UserSessionData struct {
	UserID          string
	DeviceID        string
	Role            string
	Platform        string
	DisplayName     string
	RealIP          string
	TokenExpireTime time.Time
	Active          bool
}

// ParseAppState maps a client-supplied app-state string to the
// session Active flag. Empty string defaults to foreground so legacy
// clients that omit the field keep today's online-on-IDENTIFY
// behaviour. Returns (active, ok); ok is false for unrecognized
// values.
func ParseAppState(s string) (bool, bool) {
	switch strings.TrimSpace(s) {
	case "", AppStateForeground:
		return true, true
	case AppStateBackground:
		return false, true
	default:
		return false, false
	}
}

// IsMobile reports whether role identifies a mobile client
// (user.mobile). Package-level and role-based so any caller holding a
// role value — not just a full session — can apply the check; the
// mobile-only authorization criterion (e.g. the access-token resume
// event) is IsMobile(session.Role).
func IsMobile(role string) bool {
	return role == RoleUserMobile
}

// HasValidIdentity runs the per-event guard's NON-EXPIRY checks against
// an already-built session: UserID present + valid UUIDv7, DeviceID
// present, Role in the allowed set, Platform in the allowed set.
// Returns true only when every identity check passes.
//
// Token expiry is validated SEPARATELY by the per-event auth guard so
// it can apply the two-tier grace-period policy (notify vs. notify +
// disconnect); it is deliberately not folded in here.
func (d UserSessionData) HasValidIdentity() bool {
	if !isValidUUIDv7(d.UserID) {
		return false
	}
	if d.DeviceID == "" {
		return false
	}
	if !isValidRole(d.Role) {
		return false
	}
	if !isValidPlatform(d.Platform) {
		return false
	}
	return true
}

// BuildSessionFromHeaders validates every gateway-injected header and
// builds a UserSessionData from them. Returns (session, true) only when
// all seven headers are present and valid; ("", false) — the zero value
// — on any failure. The caller disconnects the socket on false.
//
// Header lookup goes through http.Header.Get for case-insensitive
// canonical matching, so a casing variant (X-Real-IP vs X-Real-Ip) can
// never silently miss.
func BuildSessionFromHeaders(h http.Header, now time.Time) (UserSessionData, bool) {
	userID := h.Get(HeaderUserID)
	deviceID := h.Get(HeaderDeviceID)
	role := h.Get(HeaderUserRole)
	platform := h.Get(HeaderPlatformID)
	displayName := h.Get(HeaderUserDisplayName)
	realIP := h.Get(HeaderRealIP)
	tokenExpireRaw := h.Get(HeaderTokenExpireTime)

	if !isValidUUIDv7(userID) {
		return UserSessionData{}, false
	}
	if deviceID == "" {
		return UserSessionData{}, false
	}
	if !isValidRole(role) {
		return UserSessionData{}, false
	}
	if !isValidPlatform(platform) {
		return UserSessionData{}, false
	}
	if displayName == "" {
		return UserSessionData{}, false
	}
	if realIP == "" {
		return UserSessionData{}, false
	}
	tokenExpire, ok := parseTokenExpire(tokenExpireRaw)
	if !ok {
		return UserSessionData{}, false
	}
	// The expiry must not already be in the past at connect time.
	if !now.Before(tokenExpire) {
		return UserSessionData{}, false
	}

	return UserSessionData{
		UserID:          userID,
		DeviceID:        deviceID,
		Role:            role,
		Platform:        platform,
		DisplayName:     displayName,
		RealIP:          realIP,
		TokenExpireTime: tokenExpire,
	}, true
}

// isValidUUIDv7 reports whether s parses as a UUID whose version is 7.
// Mirrors the existing validation pattern used elsewhere in the repo
// (uuid.Parse + Version()==7).
func isValidUUIDv7(s string) bool {
	if s == "" {
		return false
	}
	id, err := uuid.Parse(s)
	return err == nil && id.Version() == 7
}

// isValidRole reports whether role is exactly one of the two accepted
// connecting-client roles.
func isValidRole(role string) bool {
	return role == RoleUserMobile || role == RoleUserWeb
}

// isValidPlatform reports whether platform is exactly one of the two
// accepted platforms.
func isValidPlatform(platform string) bool {
	return platform == PlatformAndroid || platform == PlatformWeb
}

// parseTokenExpire parses the X-Token-Expire-Time header into an
// absolute time. The JWT `exp` claim is an integer count of seconds
// since the Unix epoch, which is the primary form the gateway injects;
// a large integer (magnitude >= 1e12) is treated as milliseconds. An
// RFC3339 string is accepted as a defensive fallback. Returns
// (time, true) on success, (zero, false) on an empty or unparseable
// value.
func parseTokenExpire(raw string) (time.Time, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}, false
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		// Heuristic: values at/above 1e12 are millisecond epochs
		// (year ~2001+ in ms); smaller integers are second epochs.
		const millisThreshold = 1_000_000_000_000
		if n >= millisThreshold {
			return time.UnixMilli(n), true
		}
		return time.Unix(n, 0), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t, true
	}
	return time.Time{}, false
}
