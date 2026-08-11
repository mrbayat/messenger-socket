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
	//   - callerDisplayName — authenticated caller's display name
	//     from UserSessionData; reaches the payload (callerDisplayName).
	Process(ctx context.Context, receiverUserID, senderUserID, senderDeviceID, callRoomID, callType, chatType, callerDisplayName string)
}

// CallEndedNotificationProcessor is the application-side
// abstraction for triggering an OUT-OF-BAND notification
// (call:ended push) when the caller cancels a still-pending
// (ringing) call via CALL_LEAVED and the callee is NOT currently
// online on their PRIMARY (mobile) device.
//
// Design mirrors CallIncomingNotificationProcessor:
//
//   - Async / fire-and-forget contract (Process never blocks the
//     caller; returns no error).
//   - Online-gated decision (online primary-device callees get
//     nothing; they already received CALL_ENDED via the
//     realtime substrate).
//   - Off-hot-path lookup discipline (the AdminOnlineDevice Redis
//     call happens INSIDE the implementation's async runner
//     closure, not on the callleaved handler's request path).
//
// Contract:
//
//   - Non-blocking: returns synchronously, work happens on the
//     AsyncRunner pool.
//   - Best-effort: presence lookup failure → log + skip (treat as
//     online; a false-positive push is annoying noise, preferable
//     to spuriously failing the leave flow).
//   - Publish failure → log + swallow.
//   - Never panics. Never fails the callleaved handler.
//
// Used by: CallLeaved handler after fanning out CALL_ENDED, only
// when Status == pending AND the leaver is the original caller.
type CallEndedNotificationProcessor interface {
	// Process triggers the call:ended notification asynchronously
	// IF the callee's primary (mobile) device is currently offline.
	// All parameters are required:
	//
	//   - receiverUserID — the callee; used for the online gate AND
	//     as the notification target (userIds).
	//   - callerUserID — the original caller who cancelled; reaches
	//     the notification payload (callerUserId).
	//   - callRoomID — server-generated UUIDv7 room id; reaches
	//     the notification payload (callRoomId).
	Process(ctx context.Context, receiverUserID, callerUserID, callRoomID string)
}
