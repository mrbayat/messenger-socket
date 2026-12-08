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

	// OfflineUserIDs returns the subset of userIDs with no PRIMARY
	// admin device online, in one pipelined round-trip. Order follows
	// first-seen unique non-empty input. Empty / blank input → empty
	// non-nil slice with no I/O. Redis-transport failure returns a
	// non-nil error and a nil slice.
	OfflineUserIDs(ctx context.Context, userIDs []string) ([]string, error)
}

// Service is the concrete AdminOnlineDeviceService backed by the
// project's Cache port. Stateless; safe for concurrent use.
type Service struct {
	cache port.Cache
}

// NewService wires the read-only service.
func NewService(cache port.Cache) *Service {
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

// OfflineUserIDs implements AdminOnlineDeviceService.OfflineUserIDs.
func (s *Service) OfflineUserIDs(ctx context.Context, userIDs []string) ([]string, error) {
	unique := uniqueNonEmpty(userIDs)
	if len(unique) == 0 {
		return []string{}, nil
	}

	cacheKeys := make([]string, len(unique))
	keyToUser := make(map[string]string, len(unique))
	for i, userID := range unique {
		key := keys.AdminOnlineDevice(userID)
		cacheKeys[i] = key
		keyToUser[key] = userID
	}

	hits, err := s.cache.GetMany(ctx, cacheKeys)
	if err != nil {
		slog.Warn("admin-online-device: OfflineUserIDs GetMany failed",
			"category", "ADMIN_ONLINE_DEVICE",
			"user_count", len(unique),
			"err", err)
		return nil, err
	}

	out := make([]string, 0, len(unique))
	for _, userID := range unique {
		key := keys.AdminOnlineDevice(userID)
		if value, ok := hits[key]; ok && len(value) > 0 {
			continue
		}
		out = append(out, userID)
	}
	return out, nil
}

func uniqueNonEmpty(userIDs []string) []string {
	if len(userIDs) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(userIDs))
	out := make([]string, 0, len(userIDs))
	for _, id := range userIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

// Compile-time assertion that Service satisfies the interface.
var _ AdminOnlineDeviceService = (*Service)(nil)
