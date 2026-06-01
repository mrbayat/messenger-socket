// Package notificationdispatcher fans a single notification event
// out to each target user via the configured NotificationProvider.
// Owns the registry-lookup discipline + per-user failure isolation.
//
// FLOW:
//
//  1. Look up notificationType in notification.IsSupported. Unknown
//     types log WARN + return (no fan-out). Almost always
//     producer/consumer drift — investigate but don't fail the
//     whole consumer.
//
//  2. Per-user loop. For each userID:
//
//       err := provider.Send(...)
//       if err != nil { log ERROR + CONTINUE }
//
//     One user's provider failure does NOT abort delivery to the
//     remaining users. Same isolation discipline as the session-
//     logout consumer's per-device fan-out.
//
// SYNCHRONOUS by design (per Phase 1 spec). If volume justifies it
// later, the dispatcher gains a bounded worker pool — the per-user
// isolation contract stays.
//
// Onion: depends only on the application-layer port
// (NotificationProvider) and domain types (notification.IsSupported).
package notificationdispatcher

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/notification"
	"socket-gateway-service/pkg/logger"
)

// Service is the notification dispatcher. Stateless beyond the
// injected provider; safe for concurrent use.
type Service struct {
	provider port.NotificationProvider
}

// NewService wires the dispatcher from its single dependency.
func NewService(provider port.NotificationProvider) *Service {
	return &Service{provider: provider}
}

// Dispatch fans the notification out to each userID. Synchronous
// per-user loop with per-iteration isolation; never panics; never
// returns an error to the caller (the handler treats dispatch as
// fire-and-forget — per-user errors are already logged here).
//
// Caller invariant: notificationType + userIDs + payload have
// already been validated by the handler. Dispatch double-checks
// only the registry membership (defensive against a future caller
// that skips validation).
func (s *Service) Dispatch(
	ctx context.Context,
	userIDs []string,
	notificationType string,
	payload map[string]interface{},
) {
	if !notification.IsSupported(notificationType) {
		logger.Warn("notification dispatcher: unsupported type; skipping fan-out",
			"category", "NOTIFICATION",
			"sub_category", "DISPATCHER",
			"notification_type", notificationType,
			"user_count", len(userIDs),
		)
		return
	}

	// Per-user fan-out with isolation. One Send error logs +
	// continues to the next user; never aborts.
	for _, userID := range userIDs {
		if err := s.provider.Send(ctx, userID, notificationType, payload); err != nil {
			logger.Error("notification dispatcher: provider send failed for user; continuing fan-out",
				"category", "NOTIFICATION",
				"sub_category", "DISPATCHER",
				"user_id", userID,
				"notification_type", notificationType,
				"err", err,
			)
			continue
		}
	}

	logger.Info("notification dispatcher: fan-out completed",
		"category", "NOTIFICATION",
		"sub_category", "DISPATCHER",
		"notification_type", notificationType,
		"user_count", len(userIDs),
	)
}
