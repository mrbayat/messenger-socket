// Package callincomingnotification is the application-layer
// processor for per-callee "you have an incoming call" push
// notifications. Triggered as part of CALL_START after the
// CALL_INCOMING realtime fan-out; the notification is published
// only when the callee's PRIMARY (mobile) device is OFFLINE
// (online callees already saw CALL_INCOMING via the realtime
// substrate, so pushing a notification on top would be redundant).
//
// Shape mirrors directmessagenotification:
//
//   - AsyncRunner.Run for off-hot-path execution.
//   - AdminOnlineDeviceService for the per-callee online gate.
//   - Closure captures all inputs by value (Go string semantics).
//
// GATING RULE: the notification is sent ONLY when the callee's
// PRIMARY (mobile) device is OFFLINE. "Online" means an
// admin-online-device entry exists for the callee
// (AdminOnlineDeviceService — the admin:online-device:{userID} key,
// present only while the primary/mobile device is connected); its
// ABSENCE means offline.
//
// On the presence lookup failure the processor fails AS-ONLINE
// (skips the push). Rationale: a false-positive push notification
// is annoying user-facing noise, so suppressing on uncertainty is
// the safe default.
//
// OPT-OUT RULE: an offline callee who has turned push notifications
// off (UserAccountService.PushNotificationsDisabled) gets no push.
// Checked only after the online gate, so online callees cost no
// settings lookup. On a settings lookup failure the push is skipped
// too: sending a push the user explicitly turned off is worse than
// missing one.
//
// Onion: depends on four application-layer abstractions
// (AdminOnlineDeviceService, UserAccountService,
// notificationpublisher.Service, AsyncRunner). No infrastructure /
// Kafka / Redis driver imports.
package callincomingnotification

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	accountsvc "socket-gateway-service/internal/application/service/account"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/notification"
)

// Service implements call.CallIncomingNotificationProcessor.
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

// Process implements CallIncomingNotificationProcessor.Process.
//
// Non-blocking by contract — submits a closure to the shared
// AsyncRunner and returns immediately. The closure runs on a
// worker goroutine with a fresh taskCtx (derived from the app's
// long-lived context, NOT the caller's request ctx). Using the
// request ctx would cancel the work the moment the callstart
// handler returns.
//
// Closure capture: all string inputs are captured by value (Go
// string semantics). Each Process call queues a fresh closure with
// its own captured values — no cross-call aliasing.
//
// HOT-PATH COST: zero new I/O on the caller's stack. The presence
// lookup (Redis GET) + the Kafka publish both happen on the
// worker goroutine. Online-callee path (the common case) does ONE
// extra Redis call inside the goroutine + returns; no Kafka
// publish — minimal off-hot-path cost.
//
// OFFLINE-CALLEE PATH: one Redis GET for presence, one
// notification-settings read (Redis, gRPC on miss), and one Kafka
// publish unless the callee opted out — all on the worker goroutine.
func (s *Service) Process(
	_ context.Context,
	receiverUserID, senderUserID, senderDeviceID, callRoomID, callType, chatType, callerDisplayName string,
) {
	// Defensive guards on inputs. The callstart handler passes these
	// from a validated payload + a server-generated room id + the
	// authenticated session, so they SHOULDN'T be empty — but a
	// missing field would either fan out to a malformed notification
	// or trigger the publisher's Validate to reject. Drop the
	// submission entirely.
	if receiverUserID == "" || senderUserID == "" || senderDeviceID == "" || callRoomID == "" {
		// TODO(observability): increment a
		// "call_incoming_notification_skip" counter for empty-input.
		return
	}

	// Closure captures inputs by value. taskCtx is the
	// AsyncRunner-derived independent context (not the caller's
	// ctx) — critical for fire-and-forget after callstart returns.
	s.async.Run(func(taskCtx context.Context) {
		// Online gate: a callee whose PRIMARY (mobile) device is
		// connected has an admin-online-device entry and already saw
		// CALL_INCOMING live via the realtime substrate — no push
		// needed. GetPrimaryDevice is a single GET; found doubles as
		// the primary device's online signal (its ABSENCE means
		// offline). The device id itself is unused here.
		_, online, err := s.adminOnlineDevice.GetPrimaryDevice(taskCtx, receiverUserID)
		if err != nil {
			// Fail-AS-ONLINE: treat as "online" (skip the
			// notification) on the presence lookup failure. A
			// false-positive push notification is user-facing
			// annoyance; a false-negative (suppressed notification
			// on a real offline callee) just means the user finds
			// out about the missed call later — much less harmful.
			slog.Warn("call-incoming-notification: presence lookup failed; skipping notification (fail-as-online)",
				"category", "NOTIFICATION",
				"sub_category", "CALL_INCOMING",
				"call_room_id", callRoomID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}

		if online {
			// Primary (mobile) device online — already saw
			// CALL_INCOMING via the substrate event. No notification
			// needed.
			// TODO(observability): increment a
			// "call_incoming_notification_skip_online" counter.
			return
		}

		disabled, err := s.account.PushNotificationsDisabled(taskCtx, receiverUserID)
		if err != nil {
			slog.Warn("call-incoming-notification: notification settings lookup failed; skipping notification",
				"category", "NOTIFICATION",
				"sub_category", "CALL_INCOMING",
				"call_room_id", callRoomID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}
		if disabled {
			return
		}

		// OFFLINE callee — publish the call:incoming notification.
		event := &notification.NotificationEventData{
			UserIDs:          []string{receiverUserID},
			NotificationType: notification.TypeCallIncoming,
			Payload: map[string]interface{}{
				"senderUserId":      senderUserID,
				"callerDeviceID":    senderDeviceID,
				"callerDisplayName": callerDisplayName,
				"callRoomId":        callRoomID,
				"callType":          callType,
				"chatType":          chatType,
				"notificationType":  notification.TypeCallIncoming,
			},
		}

		if err := s.publisher.Publish(taskCtx, event); err != nil {
			// Publish failure — log + swallow. CALL_RINGING /
			// CALL_INCOMING have already been emitted; never
			// propagate this error into the call flow.
			slog.Error("call-incoming-notification: publish failed; swallowing",
				"category", "NOTIFICATION",
				"sub_category", "CALL_INCOMING",
				"call_room_id", callRoomID,
				"receiver_id", receiverUserID,
				"err", err,
			)
			return
		}

		slog.Info("call-incoming-notification: call:incoming published for offline callee",
			"category", "NOTIFICATION",
			"sub_category", "CALL_INCOMING",
			"call_room_id", callRoomID,
			"receiver_id", receiverUserID,
		)
	})
}

// Compile-time assertion: Service satisfies the domain interface.
var _ call.CallIncomingNotificationProcessor = (*Service)(nil)
