// Package directmessagenotification is the application-layer
// processor for per-receiver "you have a new direct message" push
// notifications. Triggered as part of the DIRECT_MESSAGE_SEND
// post-ack fanout; the notification is published only when the
// receiver is OFFLINE (online receivers already saw the message via
// the realtime substrate event, so pushing a notification on top
// would be redundant + annoying noise).
//
// Shape:
//
//   - AsyncRunner.Run for off-hot-path execution.
//   - AdminOnlineDeviceService for the per-receiver online gate.
//   - Closure captures all inputs by value (Go string semantics).
//
// GATING RULE: the notification is sent ONLY when the receiver's
// PRIMARY (mobile) device is OFFLINE. "Online" means an
// admin-online-device entry exists for the receiver
// (AdminOnlineDeviceService — the admin:online-device:{userID} key,
// present only while the primary/mobile device is connected); its
// ABSENCE means offline. An online receiver is already connected to
// the realtime substrate and saw the message live, so a push on top
// would be redundant noise.
//
// On the presence lookup failure the processor fails AS-ONLINE (skips
// the push). Rationale: a false-positive push notification is annoying
// user-facing noise (the phone buzzes for a message the user may be
// actively viewing), so suppressing on uncertainty is the safe
// default.
//
// OPT-OUT RULE: an offline receiver who has turned push notifications
// off (UserAccountService.PushNotificationsDisabled) gets no push.
// Checked only after the online gate, so online receivers cost no
// settings lookup. On a settings lookup failure the push is skipped
// too: sending a push the user explicitly turned off is worse than
// missing one.
//
// Onion: depends on four application-layer abstractions
// (AdminOnlineDeviceService, UserAccountService,
// notificationpublisher.Service, AsyncRunner). No infrastructure /
// Kafka / Redis driver imports.
package directmessagenotification

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	accountsvc "socket-gateway-service/internal/application/service/account"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/notification"
)

// Service implements directmessage.MessageNotificationProcessor.
type Service struct {
	adminOnlineDevice adminonlinedevicesvc.AdminOnlineDeviceService
	account           accountsvc.UserAccountService
	publisher         *notificationpublishersvc.Service
	async             port.AsyncRunner
}

// NewService wires the processor from its four dependencies.
// The AsyncRunner is the project-wide bounded worker pool — the same
// instance shared by every async-publisher. Per-task timeout, queue
// size, and shutdown drain are configured at runner construction
// (ASYNC_RUNNER_* env). This processor does NOT manage its own pool.
func NewService(
	adminOnlineDevice adminonlinedevicesvc.AdminOnlineDeviceService,
	account accountsvc.UserAccountService,
	publisher *notificationpublishersvc.Service,
	async port.AsyncRunner,
) *Service {
	return &Service{
		adminOnlineDevice: adminOnlineDevice,
		account:           account,
		publisher:         publisher,
		async:             async,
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
// Closure capture: chatID, receiverUserID, senderUserID, messageID,
// messageType are captured by value (Go string semantics). Each
// Process call queues a fresh closure with its own captured
// values — no cross-call aliasing.
//
// HOT-PATH COST: zero new I/O on the caller's stack. The presence
// lookup (Redis GET) + the Kafka publish both happen on the
// worker goroutine. Online-receiver path (the common case) does ONE
// extra Redis call inside the goroutine + returns; no Kafka
// publish — minimal off-hot-path cost.
//
// OFFLINE-RECEIVER PATH: one Redis GET for presence, one
// notification-settings read (Redis, gRPC on miss), and one Kafka
// publish unless the receiver opted out — all on the worker goroutine.
func (s *Service) Process(
	_ context.Context,
	chatID, receiverUserID, senderUserID, messageID, messageType string,
) {
	// Defensive guards on inputs. The send handler passes these
	// from a validated payload + a server-generated envelope, so
	// they SHOULDN'T be empty — but a missing field would either
	// fan out to a malformed notification or trigger the
	// publisher's Validate to reject. Drop the submission entirely.
	if chatID == "" || receiverUserID == "" || senderUserID == "" || messageID == "" {
		// TODO(observability): increment a
		// "message_notification_skip" counter for empty-input.
		return
	}

	// Closure captures inputs by value. taskCtx is the
	// AsyncRunner-derived independent context (not the caller's
	// ctx) — critical for fire-and-forget after the send returns.
	s.async.Run(func(taskCtx context.Context) {
		// Online gate: a receiver whose PRIMARY (mobile) device is
		// connected has an admin-online-device entry and already saw
		// the message live via the realtime substrate — no push
		// needed. GetPrimaryDevice is a single GET; found doubles as
		// the primary device's online signal (its ABSENCE means
		// offline). The device id itself is unused here.
		_, online, err := s.adminOnlineDevice.GetPrimaryDevice(taskCtx, receiverUserID)
		if err != nil {
			// Fail-AS-ONLINE: treat as "online" (skip the
			// notification) on the presence lookup failure. A
			// false-positive push notification is user-facing
			// annoyance (their phone buzzes for a chat they may be
			// actively viewing); a false-negative (suppressed
			// notification on a real offline receiver) just means
			// the user finds out about the new message on their
			// next chat-list refresh — much less harmful.
			slog.Warn("direct-message-notification: presence lookup failed; skipping notification (fail-as-online)",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_DIRECT_NEW",
				"chat_id", chatID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}

		if online {
			// Primary (mobile) device online — already saw the
			// message via the substrate event. No notification needed.
			// TODO(observability): increment a
			// "message_notification_skip_online" counter.
			return
		}

		disabled, err := s.account.PushNotificationsDisabled(taskCtx, receiverUserID)
		if err != nil {
			slog.Warn("direct-message-notification: notification settings lookup failed; skipping notification",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_DIRECT_NEW",
				"chat_id", chatID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}
		if disabled {
			return
		}

		// OFFLINE receiver — publish the chat:direct:new
		// notification. Payload is {messageId, chatId, messageType,
		// senderUserId} — no extras (no chatTitle, no preview; the
		// push provider resolves displayable text at the delivery
		// boundary).
		event := &notification.NotificationEventData{
			UserIDs:          []string{receiverUserID},
			NotificationType: notification.TypeChatDirectNew,
			Payload: map[string]interface{}{
				"messageId":    messageID,
				"chatId":       chatID,
				"messageType":  messageType,
				"senderUserId": senderUserID,
			},
		}

		if err := s.publisher.Publish(taskCtx, event); err != nil {
			// Publish failure — log + swallow. The send response
			// has already returned to the client; never propagate
			// this error. The user just won't get a push for THIS
			// message; the next message they receive while still
			// inactive will trigger another notification attempt.
			slog.Error("direct-message-notification: publish failed; swallowing",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_DIRECT_NEW",
				"chat_id", chatID,
				"receiver_id", receiverUserID,
				"message_id", messageID,
				"err", err,
			)
			return
		}

		slog.Info("direct-message-notification: chat:direct:new published for offline receiver",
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
