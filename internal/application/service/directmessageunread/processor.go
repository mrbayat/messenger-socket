// Package directmessageunread is the application-layer processor for
// per-receiver unread-counter maintenance on DIRECT_MESSAGE_SEND.
// Submits the active-chat check + unread increment to the shared
// AsyncRunner so the realtime delivery path returns immediately,
// never waiting on Redis.
//
// Onion: depends on the AsyncRunner port and two application
// services (ActiveChatSessionService, ChatUnreadService). The
// Redis driver and the worker-pool plumbing live behind those
// abstractions and never cross this boundary.
package directmessageunread

import (
	"context"
	"fmt"
	"os"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	activechatsessionsvc "github.com/matfa/api-gateway-websocket/internal/application/service/activechatsession"
	chatunreadsvc "github.com/matfa/api-gateway-websocket/internal/application/service/chatunread"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
)

// Service implements directmessage.UnreadProcessor.
type Service struct {
	sessions activechatsessionsvc.ActiveChatSessionService
	unread   chatunreadsvc.ChatUnreadService
	async    port.AsyncRunner
}

// NewService wires the processor from its three dependencies. The
// AsyncRunner is the project-wide bounded worker pool — its
// per-task timeout, queue size, and shutdown drain are all
// configured at runner construction (ASYNC_RUNNER_* env vars).
// This processor does NOT manage its own pool; reusing the shared
// runner avoids per-feature pool sprawl and keeps shutdown
// coordination centralised at the Wire cleanup chain.
func NewService(
	sessions activechatsessionsvc.ActiveChatSessionService,
	unread chatunreadsvc.ChatUnreadService,
	async port.AsyncRunner,
) *Service {
	return &Service{
		sessions: sessions,
		unread:   unread,
		async:    async,
	}
}

// Process implements directmessage.UnreadProcessor.Process.
//
// The contract (interface doc covers it in full): non-blocking,
// returns no error, fail-CLOSED on IsActive lookup error
// (increment anyway because a missed unread is worse than a
// false-positive badge).
//
// Closure capture: the closure captures CHATID and RECEIVERUSERID
// as plain strings — small, cheap, no risk of leaking large
// objects. The closure does NOT capture the caller's ctx; the
// async runner derives its own task ctx from the application
// long-lived context with the runner's per-task timeout (see
// runner.exec). This is critical — using the caller's ctx would
// cancel the unread work the moment the handler returns.
func (s *Service) Process(_ context.Context, chatID, receiverUserID string) {
	if chatID == "" || receiverUserID == "" {
		// Defensive guard: empty inputs would cascade into
		// IsActive's empty-id validation error and then a
		// fail-closed increment with empty keys. Drop the
		// submission entirely instead.
		// TODO(observability): increment a "unread_processor_skip"
		// counter for the empty-input case.
		return
	}

	// The closure captures chatID and receiverUserID by value
	// (Go string semantics). Each Process call queues a fresh
	// closure with its own captured strings — no cross-call
	// aliasing.
	s.async.Run(func(taskCtx context.Context) {
		// IsActive parameter order is (ctx, userID, chatID) —
		// userID FIRST, chatID SECOND — per the
		// ActiveChatSessionService contract (Phase 18). Easy to
		// invert silently; the inline naming below states which
		// argument is which.
		active, err := s.sessions.IsActive(taskCtx, receiverUserID, chatID)
		if err != nil {
			// Fail-CLOSED: treat as "not active" so the unread
			// counter increments below. A false-positive unread
			// badge clears the next time the user opens the chat;
			// a false-negative (silent missed message) is
			// unrecoverable.
			//
			// TODO(observability): log + metric the IsActive
			// failure so a chronic outage is detectable.
			fmt.Fprintf(os.Stderr,
				"direct-message-unread: IsActive failed (fail-closed): chat=%s receiver=%s err=%v\n",
				chatID, receiverUserID, err,
			)
			active = false
		}

		if active {
			// Receiver is currently viewing the chat — they saw
			// the message via the realtime delivery fan-out.
			// Nothing to track. (TODO observability: increment
			// an "unread_skip_active" counter.)
			return
		}

		// IncrementUnread parameter order is (ctx, chatID,
		// userIDs) per the corrected signature from the
		// bug-fix phase: ONE chat, MANY users. Direct messages
		// have one receiver, so the slice is single-element.
		// Single-element slice triggers a single pipelined INCR.
		if err := s.unread.IncrementUnread(taskCtx, chatID, []string{receiverUserID}); err != nil {
			// TODO(observability): log + metric the IncrementUnread
			// failure. Don't propagate — the runner's recover()
			// surfaces panics, not regular errors, and there's no
			// retry policy at this layer (best-effort by contract).
			fmt.Fprintf(os.Stderr,
				"direct-message-unread: IncrementUnread failed: chat=%s receiver=%s err=%v\n",
				chatID, receiverUserID, err,
			)
		}
	})
}

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.UnreadProcessor = (*Service)(nil)
