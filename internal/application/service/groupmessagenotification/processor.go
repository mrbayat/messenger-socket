// Package groupmessagenotification is the application-layer processor
// for per-member "you have a new group message" push notifications.
// Triggered after a successful group:send:message fan-out; the push
// is published only for members whose PRIMARY (mobile) device is
// OFFLINE — online members already saw group:receive:message live.
//
// Shape:
//
//   - AsyncRunner.Run for off-hot-path execution.
//   - AdminOnlineDeviceService.OfflineUserIDs for one pipelined
//     offline filter across the whole roster.
//   - One Kafka publish with all offline UserIDs (consumer fans out).
//
// PushNotificationsDisabled is intentionally not checked in this
// phase — every offline member is a push candidate.
//
// Onion: AdminOnlineDeviceService, notificationpublisher.Service,
// AsyncRunner. No infrastructure imports.
package groupmessagenotification

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/port"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/notification"
)

// Service implements groupmessaging.MessageNotificationProcessor.
type Service struct {
	adminOnlineDevice adminonlinedevicesvc.AdminOnlineDeviceService
	publisher         *notificationpublishersvc.Service
	async             port.AsyncRunner
}

// NewService wires the processor.
func NewService(
	adminOnlineDevice adminonlinedevicesvc.AdminOnlineDeviceService,
	publisher *notificationpublishersvc.Service,
	async port.AsyncRunner,
) *Service {
	return &Service{
		adminOnlineDevice: adminOnlineDevice,
		publisher:         publisher,
		async:             async,
	}
}

// Process implements MessageNotificationProcessor.Process.
//
// Non-blocking: queues one AsyncRunner task that:
//  1. Resolves offline members via OfflineUserIDs (one Redis pipeline).
//  2. Publishes a single chat:group:new with all offline UserIDs.
//
// Presence lookup failure → fail-as-online (skip push).
func (s *Service) Process(
	_ context.Context,
	groupID, senderUserID, senderDeviceID, messageID, messageType string,
	memberUserIDs []string,
) {
	if !eligibleForPush(groupID, senderUserID, senderDeviceID, messageID, messageType, memberUserIDs) {
		return
	}

	candidates := excludeUser(memberUserIDs, senderUserID)
	if len(candidates) == 0 {
		return
	}

	s.async.Run(func(taskCtx context.Context) {
		offline, err := s.adminOnlineDevice.OfflineUserIDs(taskCtx, candidates)
		if err != nil {
			slog.Warn("group-message-notification: offline lookup failed; skipping notifications (fail-as-online)",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_GROUP_NEW",
				"group_id", groupID,
				"member_count", len(candidates),
				"err", err,
			)
			return
		}
		if len(offline) == 0 {
			return
		}

		event := &notification.NotificationEventData{
			UserIDs:          offline,
			NotificationType: notification.TypeChatGroupNew,
			Payload: map[string]interface{}{
				"messageId":      messageID,
				"groupId":        groupID,
				"messageType":    messageType,
				"senderUserId":   senderUserID,
				"senderDeviceId": senderDeviceID,
			},
		}
		if err := s.publisher.Publish(taskCtx, event); err != nil {
			slog.Error("group-message-notification: publish failed; swallowing",
				"category", "NOTIFICATION",
				"sub_category", "CHAT_GROUP_NEW",
				"group_id", groupID,
				"offline_count", len(offline),
				"message_id", messageID,
				"err", err,
			)
			return
		}
		slog.Info("group-message-notification: chat:group:new published for offline members",
			"category", "NOTIFICATION",
			"sub_category", "CHAT_GROUP_NEW",
			"group_id", groupID,
			"offline_count", len(offline),
			"message_id", messageID,
		)
	})
}

// eligibleForPush is true only for body messages (messageType "1")
// with the required ids and at least one fan-out member.
func eligibleForPush(groupID, senderUserID, senderDeviceID, messageID, messageType string, memberUserIDs []string) bool {
	if groupID == "" || senderUserID == "" || senderDeviceID == "" || messageID == "" {
		return false
	}
	if messageType != bodyMessageType {
		return false
	}
	return len(memberUserIDs) > 0
}

const bodyMessageType = "1"

func excludeUser(ids []string, exclude string) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" || id == exclude {
			continue
		}
		out = append(out, id)
	}
	return out
}

var _ groupmessaging.MessageNotificationProcessor = (*Service)(nil)
