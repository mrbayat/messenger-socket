// Package account is the application-layer orchestration for the
// user-account data set. Cache-first reads, gRPC fallback, business
// rules that compose those reads (e.g. LastSeenVisibility).
//
// Onion: this package depends only on application ports
// (Cache, UserAccountClient) and on domain types. It does not import
// any infrastructure driver — the gRPC adapter from Phase 7 and the
// Redis adapter from Phase 1 plug in by satisfying their respective
// ports.
package account

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/account"
)

// UserAccountService is the reusable application-layer surface every
// feature consumes for account-related reads. Defined as an interface
// so future use cases can take the abstraction directly (and so a
// stub implementation can be injected in tests once those land).
type UserAccountService interface {
	GetUserPrivacySettings(ctx context.Context, userID string) (account.UserPrivacySettings, error)
	GetUserNotificationSettings(ctx context.Context, userID string) (account.UserNotificationSettings, error)
	LastSeenVisibility(ctx context.Context, userID string) (bool, error)
}

// Service is the canonical implementation. Cache-first orchestration is
// inline (it's five lines per method); a Strategy struct would add
// indirection without earning it.
type Service struct {
	cache  port.Cache
	client port.UserAccountClient
}

// NewService wires the service from its two dependencies. Both come
// from existing infrastructure adapters via DI — no new transport
// code lives here.
func NewService(cache port.Cache, client port.UserAccountClient) *Service {
	return &Service{cache: cache, client: client}
}

// GetUserPrivacySettings runs the cache-first read for privacy settings.
//
// Sequence:
//  1. Validate userID (fail fast before any I/O).
//  2. Try Redis. Hit + valid JSON → return.
//  3. Miss / backend error / bad JSON → call the gRPC client and
//     return its result (or its error, unchanged).
//
// Cache writes are deliberately out of scope for Phase 8 — they land
// when the data-producing flows are wired up.
func (s *Service) GetUserPrivacySettings(ctx context.Context, userID string) (account.UserPrivacySettings, error) {
	if userID == "" {
		return account.UserPrivacySettings{}, ErrEmptyUserID
	}
	if v, hit := fetchJSON[account.UserPrivacySettings](ctx, s.cache, keys.AccountPrivacy(userID)); hit {
		return v, nil
	}
	return s.client.GetUserPrivacySettings(ctx, userID)
}

// GetUserNotificationSettings runs the cache-first read for notification
// settings. Same shape as GetUserPrivacySettings.
func (s *Service) GetUserNotificationSettings(ctx context.Context, userID string) (account.UserNotificationSettings, error) {
	if userID == "" {
		return account.UserNotificationSettings{}, ErrEmptyUserID
	}
	if v, hit := fetchJSON[account.UserNotificationSettings](ctx, s.cache, keys.AccountNotification(userID)); hit {
		return v, nil
	}
	return s.client.GetUserNotificationSettings(ctx, userID)
}

// LastSeenVisibility composes the privacy read into a boolean answer.
// Errors propagate verbatim — callers decide their own degradation
// policy. The "default to visible" rule applies only when the upstream
// service has not yet recorded a value (the Visibility zero value);
// any explicit value (including unknown ones) is honoured by
// Visibility.IsVisible.
func (s *Service) LastSeenVisibility(ctx context.Context, userID string) (bool, error) {
	settings, err := s.GetUserPrivacySettings(ctx, userID)
	if err != nil {
		return false, err
	}
	if settings.LastSeenVisibility == "" {
		// Documented policy: when the upstream service has not yet
		// written a value for this user, treat it as visible. This
		// matches the legacy behaviour and is a deliberate product
		// decision, not a swallowed error.
		return true, nil
	}
	return settings.LastSeenVisibility.IsVisible(), nil
}
