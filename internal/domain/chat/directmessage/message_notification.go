package directmessage

import "context"

// MessageNotificationProcessor is the application-side abstraction
// for triggering an OUT-OF-BAND notification (currently a
// chat:direct:new push) when the receiver of a direct message is
// NOT currently active in the chat.
//
// Design:
//
//   - Async / fire-and-forget contract (Process never blocks the
//     caller; returns no error).
//   - IsActive-gated decision (active receivers get nothing; they
//     already saw the realtime substrate event).
//   - Off-hot-path lookup discipline (the IsActive Redis call
//     happens INSIDE the implementation's async runner closure,
//     not on the send handler's request path).
//
// Contract:
//
//   - Non-blocking: returns synchronously, work happens on the
//     AsyncRunner pool.
//   - Best-effort: IsActive lookup failure → log + skip (treat as
//     active; the active path is a no-op so failing-as-active is
//     the SAFE default — a false-positive notification is annoying
//     noise, which is preferable to spuriously failing the send).
//   - Publish failure → log + swallow. The consumer's per-user
//     dispatch isolation handles downstream failures.
//   - Never panics. Never fails the send handler.
//
// Used by: DirectMessageSend handler's dispatchAsyncFanout, after
// the receiver delivery dispatch and before h.senderSync.Dispatch.
type MessageNotificationProcessor interface {
	// Process triggers the chat:direct:new notification asynchronously
	// IF the receiver is currently inactive in the chat. All
	// parameters are required:
	//
	//   - chatID, receiverUserID — used for the IsActive lookup AND
	//     reach the notification payload (chatId on the wire).
	//   - senderUserID — authenticated sender; reaches the
	//     notification payload (senderUserId).
	//   - messageID — server-generated UUIDv7 from the send envelope;
	//     reaches the notification payload (messageId).
	//   - messageType — the message-type enum; reaches the
	//     notification payload (messageType) as its JSON form. The
	//     type's String() / MarshalJSON handles the stringification.
	Process(ctx context.Context, chatID, receiverUserID, senderUserID, messageID, messageType string)
}
