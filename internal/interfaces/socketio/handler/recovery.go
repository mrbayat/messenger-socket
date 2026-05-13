package handler

import (
	"context"
	"fmt"
	"os"

	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
)

// HandlerFunc is the project's wrappable shape for one Socket.IO
// event invocation. It captures the originating socket id at bind
// time (the per-socket closure in Bind() supplies it), receives the
// Socket.IO event's variadic args as a slice, and returns an error
// indicating whether the invocation completed normally.
//
// Contract (the wrapper depends on this):
//
//   - Return nil for ANY expected outcome — success, validation
//     failure (envelope already emitted), block rejection (silent
//     drop), unknown-action default, etc. Handler bodies own their
//     own response shapes for these cases.
//   - Return non-nil ONLY for genuinely unexpected internal failures
//     (programming bugs, infra outages, panics caught upstream).
//     The wrapper translates this into an INTERNAL_SERVER_ERROR
//     emit to the originating socket.
//
// Breaking this contract — e.g., returning a validation error
// instead of emitting the validation envelope and returning nil —
// produces a double emit (the handler's structured response PLUS
// INTERNAL_SERVER_ERROR on top). The handler bodies in this
// codebase return nil for handled outcomes precisely so this
// contract holds.
type HandlerFunc func(ctx context.Context, socketID string, args []any) error

// WithErrorRecovery is the gateway's centralised panic/error
// recovery decorator for Socket.IO event handlers. It is the
// SINGLE place in the codebase that calls recover() — handler
// bodies do NOT scatter `defer recover()` calls.
//
// Behaviour:
//   - Panic in the inner: caught via defer recover(); INTERNAL_
//     SERVER_ERROR emitted to the originating socket; the wrapper
//     returns an error describing the panic for upstream logging.
//     The Socket.IO event loop survives.
//   - Non-nil error from the inner: INTERNAL_SERVER_ERROR emitted
//     to the originating socket; the wrapper returns the original
//     error unchanged for upstream logging.
//   - Nil error from the inner: pass through unchanged.
//
// Why a wrapper rather than a `try/catch`-style helper inside each
// handler:
//   - One source of truth for the recover() semantics, the event
//     name to emit, and the secondary "what if the emit itself
//     fails?" logic. Scattering this across N handlers would drift.
//   - Future cross-cutting concerns (metrics, tracing,
//     rate-limiting) compose as additional decorators around the
//     inner without changing handler bodies.
//
// The eventName parameter is for diagnostic context only — used
// in the panic-formatted error message and the (TODO) future log
// site. It does not affect the wire-level event emitted: that is
// fixed by domain contract to INTERNAL_SERVER_ERROR.
//
// TODO(consistency): apply this wrapper to every event handler
// in the registry — CHAT_JOIN, CHAT_LEAVE, CHAT_TYPING_START,
// CHAT_TYPING_END, USER_PRESENCE_UPDATE, HEARTBEAT. Today only
// DIRECT_MESSAGE_SEND is wrapped (the spec's primary scope) and
// the others retain their phase-original "best-effort closure"
// shape. The fix is mechanical: extract their closure bodies into
// methods returning error and apply WithErrorRecovery in Bind.
func WithErrorRecovery(
	inner HandlerFunc,
	responder domainsocketio.InternalErrorResponder,
	eventName string,
) HandlerFunc {
	return func(ctx context.Context, socketID string, args []any) (err error) {
		defer func() {
			if r := recover(); r != nil {
				// TODO(observability): log panic with stack +
				// increment "handler_panic_total{event=eventName}".
				// stderr is the placeholder until structured logging
				// lands; same pattern as the Kafka consumer-runner.
				fmt.Fprintf(os.Stderr,
					"socket handler panic: event=%s socket=%s panic=%v\n",
					eventName, socketID, r,
				)
				if emitErr := responder.EmitInternalError(ctx, socketID); emitErr != nil {
					// TODO(observability): log emit failure.
					fmt.Fprintf(os.Stderr,
						"socket handler: failed to emit internal error: event=%s socket=%s emitErr=%v\n",
						eventName, socketID, emitErr,
					)
				}
				err = fmt.Errorf("handler panic on %s: %v", eventName, r)
				return
			}

			if err != nil {
				// TODO(observability): log handler error +
				// increment "handler_error_total{event=eventName}".
				fmt.Fprintf(os.Stderr,
					"socket handler error: event=%s socket=%s err=%v\n",
					eventName, socketID, err,
				)
				if emitErr := responder.EmitInternalError(ctx, socketID); emitErr != nil {
					// TODO(observability): log emit failure.
					fmt.Fprintf(os.Stderr,
						"socket handler: failed to emit internal error: event=%s socket=%s emitErr=%v\n",
						eventName, socketID, emitErr,
					)
				}
				// Keep the original err so callers (logs/metrics)
				// see the underlying cause, not just "wrapper ran".
			}
		}()

		return inner(ctx, socketID, args)
	}
}
