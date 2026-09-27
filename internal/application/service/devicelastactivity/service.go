// Package devicelastactivity reads per-device last-activity timestamps
// from Redis keys owned by the presence service:
//
//	presence:last_activity:{deviceID}
//
// The gateway does not write these keys. Lookups are batched through
// Cache.GetMany (one pipelined GET round-trip). A missing key is not
// an error — that device maps to a nil timestamp.
//
// Onion: depends only on the Cache port and the domain key-builder.
package devicelastactivity

import (
	"context"
	"strconv"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
)

// DeviceLastActivityService is the reusable surface for last-activity
// lookups. Future consumers depend on this interface.
type DeviceLastActivityService interface {
	// GetLastActivities returns the last-activity Unix-millis
	// timestamp for each deviceID. Every non-empty input id is a
	// key in the map. A missing Redis key or an unparseable value
	// is a nil pointer for that device, not an error.
	//
	// Empty deviceIDs returns an empty non-nil map with no I/O.
	// Empty strings in the slice are skipped. Duplicates keep the
	// first occurrence. Cache transport errors propagate.
	GetLastActivities(ctx context.Context, deviceIDs []string) (map[string]*int64, error)
}

type lastActivityCache interface {
	GetMany(ctx context.Context, keys []string) (map[string][]byte, error)
}

// Service is the canonical DeviceLastActivityService.
type Service struct {
	cache lastActivityCache
}

// NewService wires the reader over the Cache port.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// GetLastActivities implements DeviceLastActivityService.GetLastActivities.
func (s *Service) GetLastActivities(ctx context.Context, deviceIDs []string) (map[string]*int64, error) {
	out := make(map[string]*int64)
	if len(deviceIDs) == 0 {
		return out, nil
	}

	unique := make([]string, 0, len(deviceIDs))
	seen := make(map[string]struct{}, len(deviceIDs))
	for _, id := range deviceIDs {
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return out, nil
	}

	redisKeys := make([]string, len(unique))
	for i, id := range unique {
		redisKeys[i] = keys.PresenceLastActivity(id)
	}

	cached, err := s.cache.GetMany(ctx, redisKeys)
	if err != nil {
		return nil, err
	}

	for i, id := range unique {
		raw, ok := cached[redisKeys[i]]
		if !ok {
			out[id] = nil
			continue
		}
		ts, valid := parseTimestamp(raw)
		if !valid {
			out[id] = nil
			continue
		}
		out[id] = &ts
	}
	return out, nil
}

func parseTimestamp(raw []byte) (int64, bool) {
	n, err := strconv.ParseInt(string(raw), 10, 64)
	if err != nil {
		return 0, false
	}
	return n, true
}

var _ DeviceLastActivityService = (*Service)(nil)
