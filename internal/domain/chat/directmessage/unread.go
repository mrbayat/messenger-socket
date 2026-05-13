package directmessage

import "context"

// UnreadProcessor decides whether the receiver of a direct message
// needs their per-chat unread counter incremented, and performs the
// increment ASYNCHRONOUSLY without blocking the caller.
//
// "Asynchronous" here means: Process returns immediately after
// enqueuing the work to the application's shared async runner; the
// actual ActiveChatSessionService.IsActive lookup and
// ChatUnreadService.IncrementUnread call happen on a worker
// goroutine. Process never blocks on Redis or any other I/O.
//
// Contract:
//
//   - Process returns NO error. Unread tracking is best-effort;
//     the calling handler cannot recover from a failure here, so
//     surfacing one would be noise. All failure modes (queue
//     saturation, IsActive errors, IncrementUnread errors) are
//     logged/metricked inside the implementation.
//
//   - The ctx argument is for forward compatibility (tracing span
//     propagation, request correlation IDs). The async work uses
//     a fresh context.Background()-derived context with its own
//     timeout, NOT the caller's ctx — the unread increment must
//     outlive the request that triggered it.
//
//   - The receiver is one user (direct messages have exactly one
//     receiver); the slice in the underlying IncrementUnread call
//     is always single-element. Group-chat unread is a separate
//     code path.
//
//   - If the receiver IS active in the chat, Process skips the
//     increment (the receiver is seeing the message via realtime
//     delivery — no unread state to track). If the receiver is
//     NOT active, the counter increments by 1.
//
//   - On IsActive lookup error, the implementation defaults to
//     "not active" (fail-CLOSED) and increments. Rationale: a
//     false-positive unread badge clears the next time the user
//     opens the chat; a false-negative (missed message, no
//     badge) is unrecoverable.
type UnreadProcessor interface {
	Process(ctx context.Context, chatID, receiverUserID string)
}
