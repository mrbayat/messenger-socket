// Package groupinfo is the application-layer orchestration for group
// info reads. Cache-first on group:info:{groupID}, gRPC fallback via
// GroupInternalClient.GetGroupConfig.
//
// Onion: depends only on application ports (Cache, GroupInternalClient)
// and on domain types. No infrastructure imports.
package groupinfo

import (
	"context"
	"encoding/json"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/group"
)

// GroupInfoService is the reusable application-layer surface for
// group-info reads. Interface so later use cases depend on the
// abstraction (and tests can stub it).
type GroupInfoService interface {
	GetGroupInfo(ctx context.Context, groupID string) (group.Group, error)
}

// Service is the canonical implementation. Cache-first orchestration
// is inline, same shape as account.Service.
type Service struct {
	cache  port.Cache
	client port.GroupInternalClient
}

// NewService wires the service from its two dependencies.
func NewService(cache port.Cache, client port.GroupInternalClient) *Service {
	return &Service{cache: cache, client: client}
}

// GetGroupInfo runs the cache-first read for one group's info.
//
// Sequence:
//  1. Validate groupID (fail fast before any I/O).
//  2. Try Redis at group:info:{groupID}. Hit + valid JSON → return.
//  3. Miss / backend error / bad JSON → call GetGroupConfig and
//     return its result (or its error, unchanged).
//
// Cache writes are out of scope — group-service owns the write path.
func (s *Service) GetGroupInfo(ctx context.Context, groupID string) (group.Group, error) {
	if groupID == "" {
		return group.Group{}, ErrEmptyGroupID
	}
	if v, hit := fetchJSON[group.Group](ctx, s.cache, keys.GroupInfo(groupID)); hit {
		return v, nil
	}
	return s.client.GetGroupConfig(ctx, groupID)
}

// fetchJSON is the same graceful-degradation contract as account:
// cache errors and bad JSON fall through to the caller (gRPC).
func fetchJSON[T any](ctx context.Context, c port.Cache, key string) (T, bool) {
	var zero T
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return zero, false
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return zero, false
	}
	return v, true
}

var _ GroupInfoService = (*Service)(nil)
