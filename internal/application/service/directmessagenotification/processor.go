// Package directmessagenotification is the application-layer
// processor for per-receiver "you have a new direct message" push
// notifications. Triggered as part of the DIRECT_MESSAGE_SEND
// post-ack fanout; the notification is published only when the
// receiver is OFFLINE (online receivers already saw the message via
// the realtime substrate event, so pushing a notification on top
// would be redundant + annoying noise).
//
// STRUCTURAL SIBLING of directmessageunread.Service — same shape:
//
//   - AsyncRunner.Run for off-hot-path execution.
//   - UserOnlineDevicesService for the per-receiver online gate.
//   - Closure captures all inputs by value (Go string semantics).
//
// GATING RULE: the notification is sent ONLY when the receiver is
// OFFLINE. "Online" means the receiver has at least one device in the
// gateway-owned online-devices SET (UserOnlineDevicesService); an
// empty set means offline. An online receiver is already connected to
// the realtime substrate and saw the message live, so a push on top
// would be redundant noise.
//
// Differs from unread in:
//
//   - Action on offline: publish a chat:direct:new notification
//     via notificationpublisher.Service instead of incrementing the
//     unread counter.
//   - Fail-as-online on the online lookup failure (vs fail-closed in
//     unread). Rationale: a false-positive push notification is
//     annoying user-facing noise (their phone buzzes for a message
//     they may be actively viewing); a missed unread badge is silent
//     data loss. Different failure modes → different defaults.
//
// Onion: depends on three application-layer abstractions
// (UserOnlineDevicesService, notificationpublisher.Service,
// AsyncRunner). No infrastructure / Kafka / Redis driver imports.
package directmessagenotification

import (
	"context"

	"socket-gateway-service/internal/application/port"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	useronlinedevicessvc "socket-gateway-service/internal/application/service/useronlinedevices"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/notification"
	"socket-gateway-service/pkg/logger"
)

// Service implements directmessage.MessageNotificationProcessor.
type Service struct {
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService
	publisher     *notificationpublishersvc.Service
	async         port.AsyncRunner
}

// NewService wires the processor from its three dependencies.
// The AsyncRunner is the project-wide bounded worker pool — same
// instance used by directmessageunread.Service and every other
// async-publisher. Per-task timeout, queue size, and shutdown
// drain are configured at runner construction (ASYNC_RUNNER_*
// env). This processor does NOT manage its own pool.
func NewService(
	onlineDevices useronlinedevicessvc.UserOnlineDevicesService,
	publisher *notificationpublishersvc.Service,
	async port.AsyncRunner,
) *Service {
	return &Service{
		onlineDevices: onlineDevices,
		publisher:     publisher,
		async:         async,
	}
}

// Process implements MessageNotificationProcessor.Process.
//
// Non-blocking by contract — submits a closure to the shared
// AsyncRunner and returns immediately. The closure runs on a
// worker goroutine with a fresh taskCtx (derived from the app's
// long-lived context, NOT the caller's request ctx). Using the
// request ctx would cancel the work the moment the send handler
// returns.
//
// Closure capture: chatID, receiverUserID, messageID, messageType
// are captured by value (Go string semantics). Each Process call
// queues a fresh closure with its own captured values — no
// cross-call aliasing.
//
// HOT-PATH COST: zero new I/O on the caller's stack. The online
// lookup (Redis SCARD) + the Kafka publish both happen on the
// worker goroutine. Online-receiver path (the common case) does ONE
// extra Redis call inside the goroutine + returns; no Kafka
// publish — minimal off-hot-path cost.
//
// OFFLINE-RECEIVER PATH: one Redis SCARD + one Kafka
// publish, both on the worker goroutine.
func (s *Service) Process(
	_ context.Context,
	chatID, receiverUserID, messageID, messageType string,
) {
	// Defensive guards on inputs. The send handler passes these
	// from a validated payload + a server-generated envelope, so
	// they SHOULDN'T be empty — but a missing field would either
	// fan out to a malformed notification or trigger the
	// publisher's Validate to reject. Drop the submission entirely.
	if chatID == "" || receiverUserID == "" || messageID == "" {
		// TODO(observability): increment a
		// "message_notification_skip" counter for empty-input.
		return
	}

	// Closure captures inputs by value. taskCtx is the
	// AsyncRunner-derived independent context (not the caller's
	// ctx) — critical for fire-and-forget after the send returns.
	s.async.Run(func(taskCtx context.Context) {
		// Online gate: a receiver with at least one device in the
		// online-devices SET is connected to the realtime substrate
		// and already saw the message live — no push needed. IsOnline
		// is a single SCARD; a missing/empty set means offline.
		online, err := s.onlineDevices.IsOnline(taskCtx, receiverUserID)
		if err != nil {
			// Fail-AS-ONLINE: treat as "online" (skip the
			// notification) on the online lookup failure. A
			// false-positive push notification is user-facing
			// annoyance (their phone buzzes for a chat they may be
			// actively viewing); a false-negative (suppressed
			// notification on a real offline receiver) just means
			// the user finds out about the new message on their
			// next chat-list refresh — much less harmful.
			//
			// Opposite of UnreadProcessor's fail-CLOSED choice (a
			// missed unread badge is silent data loss; a missed
			// notification just defers discovery).
			logger.Warn("direct-message-notification: online lookup failed; skipping notification (fail-as-online)",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_DIRECT_NEW",
				"chat_id", chatID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}

		if online {
			// Online receiver — already saw the message via the
			// substrate event. No notification needed.
			// TODO(observability): increment a
			// "message_notification_skip_online" counter.
			return
		}

		// OFFLINE receiver — publish the chat:direct:new
		// notification. Payload is EXACTLY {messageId, chatId,
		// messageType} — no extras (no senderId, no chatTitle, no
		// preview; the push provider resolves displayable text at
		// the delivery boundary).
		event := &notification.NotificationEventData{
			UserIDs:          []string{receiverUserID},
			NotificationType: notification.TypeChatDirectNew,
			Payload: map[string]interface{}{
				"messageId":   messageID,
				"chatId":      chatID,
				"messageType": messageType,
			},
		}

		if err := s.publisher.Publish(taskCtx, event); err != nil {
			// Publish failure — log + swallow. The send response
			// has already returned to the client; never propagate
			// this error. The user just won't get a push for THIS
			// message; the next message they receive while still
			// inactive will trigger another notification attempt.
			logger.Error("direct-message-notification: publish failed; swallowing",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_DIRECT_NEW",
				"chat_id", chatID,
				"receiver_id", receiverUserID,
				"message_id", messageID,
				"err", err,
			)
			return
		}

		logger.Info("direct-message-notification: chat:direct:new published for offline receiver",
			"category", "NOTIFICATION",
			"sub_category", "CHAT_DIRECT_NEW",
			"chat_id", chatID,
			"receiver_id", receiverUserID,
			"message_id", messageID,
		)
	})
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.MessageNotificationProcessor = (*Service)(nil)
