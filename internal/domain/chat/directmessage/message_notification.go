package directmessage

import "context"

// MessageNotificationProcessor is the application-side abstraction
// for triggering an OUT-OF-BAND notification (currently a
// chat:direct:new push) when the receiver of a direct message is
// NOT currently active in the chat.
//
// Structural twin of UnreadProcessor:
//
//   - Same async / fire-and-forget contract (Process never blocks
//     the caller; returns no error).
//   - Same IsActive-gated decision (active receivers get nothing;
//     they already saw the realtime substrate event).
//   - Same off-hot-path lookup discipline (the IsActive Redis call
//     happens INSIDE the implementation's async runner closure,
//     not on the send handler's request path).
//
// Differs from UnreadProcessor only in the action on inactive
// (publish a notification vs increment an unread counter) and the
// extra two parameters (messageID, messageType) needed to populate
// the notification payload.
//
// Why a SECOND IsActive lookup vs sharing UnreadProcessor's: the
// "DirectMessageSend logic is UNCHANGED" invariant forbids
// modifying the unread processor to also drive notifications. The
// duplicate Redis SISMEMBER per send is the accepted cost of clean
// separation — it's async, bounded by the shared AsyncRunner pool,
// and adds zero hot-path latency. If a third IsActive-gated
// consumer appears, extract a shared "WhenReceiverInactive" helper
// at that point.
//
// Contract:
//
//   - Non-blocking: returns synchronously, work happens on the
//     AsyncRunner pool.
//   - Best-effort: IsActive lookup failure → log + skip (treat as
//     active; the active path is a no-op so failing-as-active is
//     the SAFE default — opposite of UnreadProcessor's fail-closed
//     because a false-positive notification is annoying noise vs a
//     missed unread badge which is silent data loss).
//   - Publish failure → log + swallow. The consumer's per-user
//     dispatch isolation handles downstream failures.
//   - Never panics. Never fails the send handler.
//
// Used by: DirectMessageSend handler's dispatchAsyncFanout, after
// h.unread.Process and before h.senderSync.Dispatch (the structural
// position is parallel to the unread processor — both run after
// the receiver substrate dispatch has succeeded).
type MessageNotificationProcessor interface {
	// Process triggers the chat:direct:new notification asynchronously
	// IF the receiver is currently inactive in the chat. All
	// parameters are required:
	//
	//   - chatID, receiverUserID — used for the IsActive lookup AND
	//     reach the notification payload (chatId on the wire).
	//   - messageID — server-generated UUIDv7 from the send envelope;
	//     reaches the notification payload (messageId).
	//   - messageType — the message-type enum; reaches the
	//     notification payload (messageType) as its JSON form. The
	//     type's String() / MarshalJSON handles the stringification.
	Process(ctx context.Context, chatID, receiverUserID, messageID, messageType string)
}
