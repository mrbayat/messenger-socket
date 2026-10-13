// Package account is the application-layer orchestration for the
// user-account data set. Cache-first reads, gRPC fallback, business
// rules that compose those reads (e.g. LastSeenVisibleForBoth).
//
// Onion: this package depends only on application ports
// (Cache, UserAccountClient) and on domain types. It does not import
// any infrastructure driver — the gRPC adapter from Phase 7 and the
// Redis adapter from Phase 1 plug in by satisfying their respective
// ports.
package account

import (
	"context"
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/account"
)

// UserAccountService is the reusable application-layer surface every
// feature consumes for account-related reads. Defined as an interface
// so future use cases can take the abstraction directly (and so a
// stub implementation can be injected in tests once those land).
type UserAccountService interface {
	GetUserPrivacySettings(ctx context.Context, userID string) (account.UserPrivacySettings, error)
	GetUserNotificationSettings(ctx context.Context, userID string) (account.UserNotificationSettings, error)
	// LastSeenVisibleForBoth reports whether BOTH senderID and
	// receiverID have their last seen visible; false as soon as either
	// one has it closed. Both settings are read in one batch (one
	// pipelined Redis round-trip, one gRPC call for cache misses).
	LastSeenVisibleForBoth(ctx context.Context, senderID, receiverID string) (bool, error)

	// PushNotificationsDisabled reports whether userID has turned push
	// notifications off (PushNotificationsEnabled == false).
	PushNotificationsDisabled(ctx context.Context, userID string) (bool, error)

	// GetUsersPrivacySettingsMany is the batch form of
	// GetUserPrivacySettings: cache-first via GetMany, then a single
	// batched gRPC call for misses. Empty userIDs returns an empty
	// non-nil map with no I/O.
	GetUsersPrivacySettingsMany(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error)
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

// GetUsersPrivacySettingsMany is the cache-first batch path for privacy
// settings.
//
// Sequence:
//  1. Empty input → empty map, no I/O.
//  2. Batch cache read via GetMany. Cache backend errors degrade
//     gracefully (same contract as fetchJSON): fall through to gRPC
//     for every user rather than failing the whole batch.
//  3. Unmarshal hits with the same encoding/json path as fetchJSON;
//     bad JSON is treated as a miss.
//  4. Batch gRPC for remaining misses; gRPC errors propagate.
func (s *Service) GetUsersPrivacySettingsMany(ctx context.Context, userIDs []string) (map[string]account.UserPrivacySettings, error) {
	if len(userIDs) == 0 {
		return make(map[string]account.UserPrivacySettings), nil
	}

	result := make(map[string]account.UserPrivacySettings, len(userIDs))

	cacheKeys := make([]string, len(userIDs))
	for i, uid := range userIDs {
		cacheKeys[i] = keys.AccountPrivacy(uid)
	}

	cached, err := s.cache.GetMany(ctx, cacheKeys)
	if err != nil {
		// Cache failure: fall through to gRPC for all users.
		// Do NOT return error — degrade gracefully on cache miss,
		// matching fetchJSON's silent fallthrough contract.
		cached = make(map[string][]byte)
	}

	missed := make([]string, 0)
	for i, uid := range userIDs {
		raw, ok := cached[cacheKeys[i]]
		if ok {
			var ps account.UserPrivacySettings
			if parseErr := json.Unmarshal(raw, &ps); parseErr == nil {
				result[uid] = ps
				continue
			}
		}
		missed = append(missed, uid)
	}

	if len(missed) == 0 {
		return result, nil
	}

	fetched, err := s.client.GetUsersPrivacySettings(ctx, missed)
	if err != nil {
		return nil, err
	}
	for uid, ps := range fetched {
		result[uid] = ps
	}

	return result, nil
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

// LastSeenVisibleForBoth applies the lastSeenVisible rule to both
// users. Both IDs are required (ErrEmptyUserID otherwise); a self chat
// (senderID == receiverID) reads the one user once. Errors propagate
// verbatim — callers decide their own degradation policy.
func (s *Service) LastSeenVisibleForBoth(ctx context.Context, senderID, receiverID string) (bool, error) {
	fmt.Println("1111111111", senderID, " ", receiverID)
	if senderID == "" || receiverID == "" {
		return false, ErrEmptyUserID
	}
	userIDs := []string{senderID}
	if receiverID != senderID {
		userIDs = append(userIDs, receiverID)
	}

	settings, err := s.GetUsersPrivacySettingsMany(ctx, userIDs)
	fmt.Println("1111111111", settings, err)
	if err != nil {
		return false, err
	}
	for _, uid := range userIDs {
		fmt.Println("3333333333333", lastSeenVisible(settings[uid]))
		// A user missing from the answer has no recorded settings:
		// the zero value, which lastSeenVisible treats as visible.
		if !lastSeenVisible(settings[uid]) {
			return false, nil
		}
	}
	fmt.Println("4444444444444444444444444")
	return true, nil
}

// lastSeenVisible maps privacy settings to the last-seen answer. The
// "default to visible" rule applies only when the upstream service has
// not yet recorded a value (the Visibility zero value); any explicit
// value (including unknown ones) is honoured by Visibility.IsVisible.
func lastSeenVisible(settings account.UserPrivacySettings) bool {
	if settings.LastSeenVisibility == "" {
		// Documented policy: when the upstream service has not yet
		// written a value for this user, treat it as visible. This
		// matches the legacy behaviour and is a deliberate product
		// decision, not a swallowed error.
		return true
	}
	return settings.LastSeenVisibility.IsVisible()
}

// PushNotificationsDisabled composes the notification-settings read into
// a boolean answer: true when the user has push notifications turned off.
// No defaulting here — the user-account service already returns
// pushNotificationsEnabled=true for users with no stored settings, so a
// false value is always an explicit opt-out. Errors (including
// ErrEmptyUserID) propagate verbatim; callers decide their own
// degradation policy.
func (s *Service) PushNotificationsDisabled(ctx context.Context, userID string) (bool, error) {
	settings, err := s.GetUserNotificationSettings(ctx, userID)
	if err != nil {
		return false, err
	}
	return !settings.PushNotificationsEnabled, nil
}
