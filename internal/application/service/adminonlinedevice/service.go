// Package adminonlinedevice is the read-only application-side
// abstraction for looking up the device an admin/mobile user is
// currently connected on from the Redis string key
// (keys.AdminOnlineDevice = admin:online-device:{userID}).
//
// Ownership of writing/deleting the key lives outside this service.
package adminonlinedevice

import (
	"context"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
)

// AdminOnlineDeviceService is the read-only application-side abstraction
// for the admin-online-device key.
type AdminOnlineDeviceService interface {
	// GetPrimaryDevice returns the device id the user's PRIMARY
	// (admin/mobile) device is currently connected on — the value of
	// the admin-online-device key. found is false when the user has no
	// primary device online (the key is absent or expired); that is
	// NOT an error. Empty userID returns ("", false, nil). Returns a
	// non-nil error only on Redis-transport failure.
	GetPrimaryDevice(ctx context.Context, userID string) (deviceID string, found bool, err error)
}

// Service is the concrete AdminOnlineDeviceService backed by the
// project's Cache port. Stateless; safe for concurrent use.
type Service struct {
	cache port.Cache
}

// NewServiceWithTTL wires the read-only service. The ttl parameter is
// retained for config/DI compatibility.
func NewServiceWithTTL(cache port.Cache, _ time.Duration) *Service {
	return &Service{cache: cache}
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
