package call

import "context"

// CallIncomingNotificationProcessor is the application-side
// abstraction for triggering an OUT-OF-BAND notification
// (call:incoming push) when the callee of a CALL_START is NOT
// currently online on their PRIMARY (mobile) device.
//
// Design mirrors directmessage.MessageNotificationProcessor:
//
//   - Async / fire-and-forget contract (Process never blocks the
//     caller; returns no error).
//   - Online-gated decision (online primary-device callees get
//     nothing; they already received CALL_INCOMING via the
//     realtime substrate).
//   - Off-hot-path lookup discipline (the AdminOnlineDevice Redis
//     call happens INSIDE the implementation's async runner
//     closure, not on the callstart handler's request path).
//
// Contract:
//
//   - Non-blocking: returns synchronously, work happens on the
//     AsyncRunner pool.
//   - Best-effort: presence lookup failure → log + skip (treat as
//     online; a false-positive push is annoying noise, preferable
//     to spuriously failing the call flow).
//   - Publish failure → log + swallow.
//   - Never panics. Never fails the callstart handler.
//
// Used by: CallStart handler after emitting CALL_INCOMING to
// callee devices.
type CallIncomingNotificationProcessor interface {
	// Process triggers the call:incoming notification asynchronously
	// IF the callee's primary (mobile) device is currently offline.
	// All parameters are required:
	//
	//   - receiverUserID — the callee; used for the online gate AND
	//     as the notification target (userIds).
	//   - senderUserID — authenticated caller; reaches the
	//     notification payload (senderUserId).
	//   - senderDeviceID — authenticated caller's device; reaches
	//     the notification payload (senderDeviceId).
	//   - callRoomID — server-generated UUIDv7 room id; reaches
	//     the notification payload (callRoomId).
	//   - callType — VOICE | VIDEO; reaches the payload (callType).
	//   - chatType — DIRECT | GROUP; reaches the payload (chatType).
	Process(ctx context.Context, receiverUserID, senderUserID, senderDeviceID, callRoomID, callType, chatType string)
}
