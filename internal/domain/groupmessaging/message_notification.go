package groupmessaging

import "context"

// MessageNotificationProcessor triggers an out-of-band push
// (chat:group:new) for group members whose PRIMARY admin device is
// offline after a successful group:send:message.
//
// Contract mirrors directmessage.MessageNotificationProcessor:
//
//   - Non-blocking: Process returns immediately; work runs on AsyncRunner.
//   - Best-effort: presence lookup failure → fail-as-online (skip push).
//   - Publish failure → log + swallow; never fails the send handler.
//   - memberUserIDs are the GMS fan-out roster (typically excluding the
//     sender); the processor still skips senderUserID defensively.
//   - senderDeviceID is the authenticated sender device and reaches
//     the notification payload (senderDeviceId).
type MessageNotificationProcessor interface {
	Process(
		ctx context.Context,
		groupID, senderUserID, senderDeviceID, messageID, messageType string,
		memberUserIDs []string,
	)
}
