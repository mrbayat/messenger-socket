// Package handler hosts the per-event Socket.IO handlers that bridge the
// inbound event-name → use-case-call gap.
//
// Adding a new event:
//  1. Define the constant in internal/domain/event/events.go.
//  2. Write a use case in internal/application/usecase/<feature>/.
//  3. Add a handler here that implements Registrar and forwards to the
//     use case.
//  4. Append the handler's constructor to provideRegistrars in
//     cmd/gateway/providers.go.
//
// That is the entire recipe — no changes to the dispatcher, the
// installer, or main are required.
//
// The installer also wires the NOT_FOUND hook: every connected socket
// gets an OnAny listener that fires for EVERY inbound event. When the
// event name isn't in the set of registered events, the listener
// emits a NOT_FOUND socket-error envelope and returns. Known events
// still hit their specific Registrar via the s.On dispatch path; the
// OnAny listener is purely additive for unknown-event detection.
package handler

import (
	"context"
	"errors"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/socketsession"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	domainsocketio "socket-gateway-service/internal/domain/socketio"

	// TODO(cleanup): temporary HELLO handshake feature — remove with the hello package.
	"socket-gateway-service/internal/interfaces/socketio/hello"
	"socket-gateway-service/pkg/logger"
)

// authBypassEvents lists inbound event names that BYPASS the auth
// middleware. IDENTIFY is here because it is the event that
// POPULATES the SocketSessionStore — gating it behind a stored
// session would be a chicken-and-egg deadlock (the very first
// event from any client could never reach its handler).
//
// Every other event requires a valid stored + Redis-verified
// session before its specific listener runs.
//
// String literals (not imported constants) — importing the
// identify package here would create an import cycle (identify
// imports this package for HandlerFunc + WithErrorRecovery). The
// literal "IDENTIFY" mirrors the identify package's EventIdentify
// constant exactly; the two must stay in sync.
//
// TODO(cleanup): remove the "IDENTIFY" entry when the identify
// package is removed. The map itself stays (real auth-handshake
// events, if any, may land here).
var authBypassEvents = map[string]struct{}{
	"IDENTIFY": {},
}

// errAuthBlocked is the sentinel error the auth middleware passes to
// the SocketMiddleware next() callback to block a specific event
// listener from running. Its content does NOT reach the application
// client: the standardized error envelope (ACCESS_DENIED /
// INTERNAL_SERVER_ERROR) was already emitted via the application
// "message" channel BEFORE this is raised. Calling next(err) is the
// library-level mechanism to prevent listener invocation; the
// Socket.IO-internal error packet that ride on the reserved channel
// is harmless noise the application client ignores (it dispatches on
// payload.event, not on Socket.IO's internal error events).
var errAuthBlocked = errors.New("auth middleware: blocked")

// Registrar is implemented by every event handler. The installer calls
// Bind on each new socket so the listener is wired exactly once per
// connection (matching Socket.IO's per-socket event semantics).
type Registrar interface {
	// Event returns the event-name constant the handler binds to. Used
	// for diagnostics; binding itself happens in Bind.
	Event() string

	// Bind installs the handler's listener on s. Implementations call
	// s.On(event, listener) once per socket.
	Bind(s *socket.Socket)
}

// Install registers a single "connection" listener on the default
// namespace and, on each new connection:
//
//  1. Asks every Registrar to bind itself to the fresh socket.
//  2. Installs an OnAny listener that emits NOT_FOUND for any inbound
//     event whose name is not in the registered set.
//
// One installer call wires the entire event surface; new handlers get
// installed automatically as they are added to the registrars slice.
//
// The errResponder dependency is the centralised SocketErrorResponder
// — same component used by the WithErrorRecovery wrapper and by
// validation paths. Routing NOT_FOUND through it guarantees the wire
// shape ({event:"NOT_FOUND", status:"error", data:{}}) matches every
// other error response in the codebase.
func Install(
	io *socket.Server,
	registrars []Registrar,
	errResponder domainsocketio.SocketErrorResponder,
	sessionStore socketsession.SocketSessionStore,
	authValidator socketsession.SocketAuthValidator,
	disconnectHandler disconnectuc.Handler,
) {
	// Build the registered-events set once at installer time. The
	// set is closed over by the per-socket OnAny listener below.
	// Membership is a single map lookup — cheap enough to do on
	// every inbound event.
	known := make(map[string]struct{}, len(registrars))
	for _, r := range registrars {
		known[r.Event()] = struct{}{}
	}
	logger.Info("socketio installer ready", "registered_events", keys(known))

	io.Of("/", nil).On("connection", func(args ...any) {
		s, ok := args[0].(*socket.Socket)
		if !ok {
			logger.Warn("socketio connection arg not *socket.Socket")
			return
		}
		// Captured once per connection — closed over by the auth
		// middleware, the disconnect hook, and the NOT_FOUND OnAny
		// listener below.
		socketID := string(s.Id())
		logger.Info("socket connected", "socket_id", socketID)

		// TODO(cleanup): temporary HELLO handshake — remove with the hello package.
		// HELLO is a connect-hook (server-initiated); IDENTIFY by
		// contrast is a client-initiated event registered via the
		// registrars slice below and allow-listed in the auth
		// middleware.
		hello.OnConnect(context.Background(), s)

		// Permanent authentication middleware.
		//
		// Installed via socket.Use so it gates EVERY event listener
		// on this socket — registry-wide application, "secure by
		// default" for future handlers added to the registrars
		// slice.
		//
		//   - HELLO is a server-initiated connect-hook (above);
		//     it never traverses this middleware (the middleware
		//     fires only on inbound events).
		//   - IDENTIFY is a client-initiated event registered via
		//     the registrars slice. It IS reachable through this
		//     middleware but is allow-listed in authBypassEvents:
		//     it is the event that POPULATES the session store,
		//     so gating it behind a stored session would deadlock.
		//
		// The middleware:
		//   1. Validates the socket's session via SocketAuthValidator
		//      (which re-reads Redis on every event for instant
		//      revocation; see auth.go's NOTE on the future cache).
		//   2. On AuthValid → next(nil), specific listener runs.
		//   3. On AuthDenied → emit ACCESS_DENIED on the application
		//      "message" channel, then next(errAuthBlocked) to stop
		//      the listener.
		//   4. On AuthInfraError → emit INTERNAL_SERVER_ERROR, then
		//      next(errAuthBlocked).
		//
		// The next(err) call blocks the listener at the library
		// level; the Socket.IO-internal error packet that ride on
		// the reserved channel is acceptable noise. The application
		// client dispatches on payload.event over the "message"
		// channel and sees only the standardized envelope.
		s.Use(func(evtArgs []any, next func(error)) {
			// Allow-list bypass. IDENTIFY is the event that
			// populates the SocketSessionStore — gating it behind
			// a stored session would be a chicken-and-egg
			// deadlock. zishang520/socket.io's SocketMiddleware
			// passes the event name as evtArgs[0]; matching the
			// OnAny contract used below.
			var eventName string
			if len(evtArgs) > 0 {
				if name, ok := evtArgs[0].(string); ok {
					eventName = name
					if _, bypass := authBypassEvents[name]; bypass {
						logger.Debug("auth bypass", "socket_id", socketID, "event", name)
						next(nil)
						return
					}
				}
			}

			_, result := authValidator.Validate(context.Background(), socketID)
			switch result {
			case socketsession.AuthValid:
				logger.Debug("auth valid", "socket_id", socketID, "event", eventName)
				next(nil)
			case socketsession.AuthDenied:
				logger.Info("auth denied", "socket_id", socketID, "event", eventName)
				_ = errResponder.EmitAccessDenied(context.Background(), socketID)
				next(errAuthBlocked)
			case socketsession.AuthInfraError:
				logger.Warn("auth infra error", "socket_id", socketID, "event", eventName)
				_ = errResponder.EmitInternalError(context.Background(), socketID)
				next(errAuthBlocked)
			default:
				logger.Error("auth unknown result", "socket_id", socketID, "event", eventName, "result", result)
				_ = errResponder.EmitInternalError(context.Background(), socketID)
				next(errAuthBlocked)
			}
		})

		// Permanent: clean up the per-socket session entry when the
		// connection drops. The SocketSessionStore is an in-memory
		// map keyed by socket id — without this cleanup it would
		// grow unbounded (one entry per connection ever made).
		// Stays even after identify/ is removed (real auth will
		// also Set into the store at connect; the disconnect
		// cleanup is reusable across both). socketID is captured
		// at the top of this connection callback (reused here).
		s.On("disconnect", func(reasonArgs ...any) {
			var reason any
			if len(reasonArgs) > 0 {
				reason = reasonArgs[0]
			}
			logger.Info("socket disconnected", "socket_id", socketID, "reason", reason)

			// ORDERING IS LOAD-BEARING. Handle reads the session
			// from the store and captures its fields into the
			// gRPC closure's locals. If sessionStore.Delete were
			// to run first, Handle's Get would return
			// (zero, false) and the cleanup would silently
			// no-op — no room leave, no DeviceOffline call.
			// Keep Handle ABOVE Delete.
			disconnectHandler.Handle(socketID)
			sessionStore.Delete(socketID)
		})

		for _, r := range registrars {
			logger.Debug("registrar bound", "socket_id", socketID, "event", r.Event())
			r.Bind(s)
		}

		// NOT_FOUND hook. OnAny fires for every inbound event on
		// this socket, including ones handled by a specific listener
		// — we filter to the unknown ones. zishang520/socket.io's
		// OnAny puts the event name as the first arg, matching
		// Node.js Socket.IO semantics. (Reusing the socketID
		// captured above for the disconnect hook.)
		s.OnAny(func(evtArgs ...any) {
			if len(evtArgs) == 0 {
				logger.Debug("OnAny empty args", "socket_id", socketID)
				return
			}
			eventName, ok := evtArgs[0].(string)
			if !ok {
				logger.Warn("OnAny non-string event name", "socket_id", socketID, "raw", evtArgs[0])
				return
			}
			if _, isKnown := known[eventName]; isKnown {
				logger.Debug("event received", "socket_id", socketID, "event", eventName)
				return
			}
			logger.Info("unknown event", "socket_id", socketID, "event", eventName)
			_ = errResponder.EmitNotFound(context.Background(), socketID)
		})
	})
}

// keys returns the keys of m as a slice — debug helper for printing
// the registered-events set. TODO: remove with the diagnostic
// prints above once the registrars set is confirmed.
func keys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
