// Package notificationhandler is the application-layer step
// between the raw-payload Kafka Consumer and the Dispatcher. It
// owns ONE responsibility: validate the parsed NotificationEventData
// + delegate to the dispatcher.
//
// Separated from the Consumer (the TopicHandler in
// internal/application/messaging/sendnotification) deliberately
// per the four-layer spec — even though the project's other Kafka
// consumers fuse "transport" + "validate + delegate" into one
// TopicHandler. The split keeps the Consumer's only job as
// "deserialize the raw body" (the deliberate-departure point) and
// keeps validation testable without spinning up Kafka.
//
// Onion: depends only on the dispatcher + domain types
// (notification.Validate).
package notificationhandler

import (
	"context"

	"socket-gateway-service/internal/application/service/notificationdispatcher"
	"socket-gateway-service/internal/domain/notification"
	"socket-gateway-service/pkg/logger"
)

// Service implements the validation + delegation step.
type Service struct {
	dispatcher *notificationdispatcher.Service
}

// NewService wires the handler from its single dependency.
func NewService(dispatcher *notificationdispatcher.Service) *Service {
	return &Service{dispatcher: dispatcher}
}

// Handle validates the parsed event and hands off to the
// dispatcher. Never returns an error — the Consumer wants a
// "handled" signal, not a propagated failure; per-user errors are
// isolated inside the dispatcher; validation failures log + return
// (the malformed message is dropped without crashing the
// consumer).
//
// data is non-nil by Consumer convention (the Consumer's
// json.Unmarshal targets a struct value; data is the address of
// it). The Validate(data) call still checks for nil defensively
// — costs one nil-check; protects against a future caller bug.
func (s *Service) Handle(ctx context.Context, data *notification.NotificationEventData) {
	if err := notification.Validate(data); err != nil {
		logger.Warn("notification handler: invalid payload; skipping",
			"category", "NOTIFICATION",
			"sub_category", "HANDLER",
			"err", err,
			// raw payload deliberately NOT logged (may contain
			// sensitive content; the producer/consumer-of-the-
			// notification's per-type schema is the place to read
			// payload keys, not this generic handler)
		)
		return
	}

	logger.Info("notification handler: event received",
		"category", "NOTIFICATION",
		"sub_category", "HANDLER",
		"notification_type", data.NotificationType,
		"user_count", len(data.UserIDs),
	)

	s.dispatcher.Dispatch(ctx, data.UserIDs, data.NotificationType, data.Payload)
}
