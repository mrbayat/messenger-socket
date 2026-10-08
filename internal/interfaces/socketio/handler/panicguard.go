package handler

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/zishang520/engine.io/v2/events"
	"github.com/zishang520/socket.io/v2/socket"

	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// errMiddlewarePanic is passed to a middleware's next() when the
// middleware panicked before deciding, so the event listener is blocked.
var errMiddlewarePanic = errors.New("socket middleware: panic")

// protectListeners re-registers every listener a Registrar bound for
// event through WithErrorRecovery, so a panic in any handler — wrapped
// by itself or not — is contained to its own socket and event.
//
// zishang520/socket.io runs each event listener on its own goroutine
// (Socket.dispatch) with no recover, where an escaping panic terminates
// the process; the wrapper runs on that same goroutine. The inner
// function never returns an error, so only the panic path is added:
// handlers keep their own error contract.
func protectListeners(s *socket.Socket, event, socketID string, responder domainsocketio.SocketErrorResponder) {
	listeners := s.Listeners(event)
	if len(listeners) == 0 {
		return
	}
	s.RemoveAllListeners(events.EventName(event))
	for _, l := range listeners {
		guarded := WithErrorRecovery(func(_ context.Context, _ string, args []any) error {
			l(args...)
			return nil
		}, responder, event)
		_ = s.On(event, func(args ...any) {
			_ = guarded(context.Background(), socketID, args)
		})
	}
}

// logPanic logs a recovered panic from a non-handler Socket.IO path
// (connection callback, middleware, OnAny, disconnect).
func logPanic(scope, socketID, eventName string, r any) {
	slog.Error("socket "+scope+" panic",
		slog.String("socket_id", socketID),
		slog.String("event", eventName),
		slog.Any("panic", r),
		slog.String("stack", string(debug.Stack())),
		logkit.Component("socketio"),
	)
}
