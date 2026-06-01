// Package push is the placeholder implementation of
// port.NotificationProvider for mobile push notifications (FCM /
// APNS / future channels). Today: pure placeholder — logs the
// intended send + returns nil. No SDK imports, no credentials, no
// HTTP calls, no device-token lookup.
//
// The placeholder exists so:
//
//   - The Consumer → Handler → Dispatcher → Provider chain is
//     wired end-to-end and exercised at runtime by the existing
//     Kafka pipeline.
//   - Future PRs replace the body of Send with the real FCM /
//     APNS integration WITHOUT touching the dispatcher, the
//     handler, the consumer, or the port interface.
//
// TODO(notification): integrate FCM + APNS. The replacement plan:
//
//  1. Add FCM-client + APNS-client config (env vars: service-
//     account JSON path for FCM, .p8 key + key ID + team ID for
//     APNS); add to config.GRPCConfig-equivalent at the right
//     place.
//  2. Add device-token lookup (Redis or per-user Cassandra row,
//     populated at device-registration time — coordinate with the
//     team that owns device registration).
//  3. Send becomes: lookup tokens for userID → batch by channel
//     (iOS via APNS, Android via FCM) → call SDK / HTTP. Map
//     channel-specific error codes (invalid-token, unregistered,
//     throttled, ...) to retryable vs non-retryable; on
//     non-retryable return non-nil so the dispatcher logs +
//     continues.
//   4. NO change to the dispatcher / handler / consumer.
package push

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/pkg/logger"
)

// Provider is the placeholder push provider. Stateless; safe for
// concurrent use.
type Provider struct{}

// NewProvider constructs the placeholder. Returns *Provider (not
// the interface) per the project's Wire convention.
func NewProvider() *Provider {
	return &Provider{}
}

// Send is a placeholder: logs the intended delivery at INFO and
// returns nil. NEVER inspects payload (may contain sensitive
// content — the real provider will read specific keys once the
// per-type schema is wired in).
//
// Returns nil unconditionally — the placeholder cannot fail. The
// real implementation returns non-nil on unrecoverable per-user
// failures.
func (p *Provider) Send(
	_ context.Context,
	userID, notificationType string,
	_ map[string]interface{},
) error {
	logger.Info("push provider: placeholder — would deliver",
		"category", "NOTIFICATION",
		"sub_category", "PUSH_PROVIDER",
		"user_id", userID,
		"notification_type", notificationType,
		// payload deliberately NOT logged (may contain sensitive
		// content; real provider will inspect specific keys only)
	)
	return nil
}

// Compile-time assertion: Provider satisfies the port.
var _ port.NotificationProvider = (*Provider)(nil)
