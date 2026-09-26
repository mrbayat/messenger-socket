// Package adminonlinedevice is the reusable application-side
// abstraction for tracking the device an admin user is currently
// connected on. It owns a single Redis string key per admin user
// (keys.AdminOnlineDevice = admin:online-device:{userID}) whose value
// is the admin's deviceID.
//
// Lifecycle:
//   - Track   on IDENTIFY when the authenticated session carries the
//     admin role — SET value=deviceID with a 30-minute TTL.
//   - Untrack on disconnect of an admin session — DELETE the key.
//
// The TTL is a safety net: an ungraceful disconnect (process crash,
// force-kill, network partition) where Untrack never runs leaves the
// key to expire within the window rather than lingering forever. A
// re-IDENTIFY before then refreshes the value (and the TTL).
//
// Onion: this package depends only on the application Cache port and
// the domain key-builder. The go-redis driver never crosses this
// boundary — same shape as userdevicequery.
//
// Authorization gating lives at the call sites (the IDENTIFY and
// disconnect handlers, which hold the session and decide via a
// role check — socketsession.IsMobile(session.Role)). This service is
// role-agnostic: it is told a userID + deviceID and persists them,
// nothing more (single-responsibility).
package adminonlinedevice

import (
	"context"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
)

// adminOnlineDeviceTTL is the lifetime applied to every
// admin:online-device:{userID} key by Track. 30 minutes: long enough
// to outlive normal session blips between reconnects, short enough
// that an abandoned entry from an ungraceful disconnect is reaped in
// a bounded window. A re-IDENTIFY within the window refreshes it.
const adminOnlineDeviceTTL = 60 * time.Minute

// AdminOnlineDeviceService is the application-side abstraction for the
// admin-online-device key. Handlers inject the interface (testable,
// swappable) rather than the concrete Service.
type AdminOnlineDeviceService interface {
	// Track records deviceID as the device userID (an admin) is
	// currently connected on — SET admin:online-device:{userID} =
	// deviceID with a 30-minute TTL. Overwrites any previous value
	// and refreshes the TTL. Empty userID/deviceID is a defensive
	// no-op. Returns a non-nil error only on Redis-transport failure;
	// callers log + swallow per the best-effort contract.
	Track(ctx context.Context, userID, deviceID string) error

	// Untrack removes the admin-online-device key for userID. DELETE
	// is idempotent: removing a missing key is not an error. Empty
	// userID is a defensive no-op. Returns a non-nil error only on
	// Redis-transport failure.
	Untrack(ctx context.Context, userID string) error

	// GetPrimaryDevice returns the device id the user's PRIMARY
	// (admin/mobile) device is currently connected on — the value of
	// the admin-online-device key. found is false when the user has no
	// primary device online (the key is absent or expired); that is
	// NOT an error. Because the key only exists while the primary
	// device is connected (Track on IDENTIFY, Untrack on disconnect,
	// 30-min TTL), found doubles as the primary device's online
	// signal. Empty userID returns ("", false, nil). Returns a non-nil
	// error only on Redis-transport failure.
	GetPrimaryDevice(ctx context.Context, userID string) (deviceID string, found bool, err error)
}

// Service is the concrete AdminOnlineDeviceService backed by the
// project's Cache port. Stateless; safe for concurrent use.
type Service struct {
	cache port.Cache
	ttl   time.Duration
}

// NewService wires the service with the package default TTL (tests).
func NewService(cache port.Cache) *Service {
	return NewServiceWithTTL(cache, adminOnlineDeviceTTL)
}

// NewServiceWithTTL wires the service with an explicit Redis key TTL.
func NewServiceWithTTL(cache port.Cache, ttl time.Duration) *Service {
	if ttl <= 0 {
		ttl = adminOnlineDeviceTTL
	}
	return &Service{cache: cache, ttl: ttl}
}

// Track implements AdminOnlineDeviceService.Track.
func (s *Service) Track(ctx context.Context, userID, deviceID string) error {
	if userID == "" || deviceID == "" {
		return nil
	}
	key := keys.AdminOnlineDevice(userID)
	if err := s.cache.Set(ctx, key, []byte(deviceID), s.ttl); err != nil {
		slog.Warn("admin-online-device: SET failed",
			"category", "ADMIN_ONLINE_DEVICE",
			"user_id", userID,
			"device_id", deviceID,
			"err", err)
		return err
	}
	slog.Debug("admin-online-device: device tracked",
		"category", "ADMIN_ONLINE_DEVICE",
		"user_id", userID,
		"device_id", deviceID,
		"ttl", s.ttl.String())
	return nil
}

// Untrack implements AdminOnlineDeviceService.Untrack.
func (s *Service) Untrack(ctx context.Context, userID string) error {
	if userID == "" {
		return nil
	}
	key := keys.AdminOnlineDevice(userID)
	if err := s.cache.Delete(ctx, key); err != nil {
		slog.Warn("admin-online-device: DELETE failed",
			"category", "ADMIN_ONLINE_DEVICE",
			"user_id", userID,
			"err", err)
		return err
	}
	slog.Debug("admin-online-device: device untracked",
		"category", "ADMIN_ONLINE_DEVICE",
		"user_id", userID)
	return nil
}

// GetPrimaryDevice implements AdminOnlineDeviceService.GetPrimaryDevice.
//
// A single GET on the admin-online-device key. A clean miss
// (found=false) means the user has no primary device online — not an
// error. Empty userID is a defensive no-op returning ("", false, nil).
func (s *Service) GetPrimaryDevice(ctx context.Context, userID string) (string, bool, error) {
	if userID == "" {
		return "", false, nil
	}
	key := keys.AdminOnlineDevice(userID)
	value, found, err := s.cache.Get(ctx, key)
	if err != nil {
		slog.Warn("admin-online-device: GET failed",
			"category", "ADMIN_ONLINE_DEVICE",
			"user_id", userID,
			"err", err)
		return "", false, err
	}
	if !found {
		return "", false, nil
	}
	return string(value), true, nil
}

// Compile-time assertion that Service satisfies the interface.
var _ AdminOnlineDeviceService = (*Service)(nil)
