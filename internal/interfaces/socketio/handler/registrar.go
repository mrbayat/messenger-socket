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
	"fmt"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/logkit"
	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/socketsession"
	disconnectuc "socket-gateway-service/internal/application/usecase/disconnect"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/interfaces/socketio/hello"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
	ratelimitmw "socket-gateway-service/internal/interfaces/socketio/ratelimit"
)

// authBypassEvents lists inbound event names that BYPASS the per-event
// auth guard.
//
// AccessTokenResume is here because its whole purpose is to RECOVER a
// socket whose access token has expired — possibly past the grace
// window, at which point the guard would disconnect the socket before
// the resume handler could run. Bypassing is safe: the resume use case
// re-verifies the JWT (signature + HS256) and its ownership against the
// stored session before touching anything.
//
// Every other event still flows through the guard, which finds the
// session built from the gateway-injected headers at connect time
// (hello.OnConnect) and re-validates it (including token expiry).
var authBypassEvents = map[string]struct{}{
	event.AccessTokenResume: {},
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
	register hello.ConnectionRegistrar,
	registerRetryBudget time.Duration,
	rateLimiter ratelimitmw.Decider,
	rlRejectOnMissingUser bool,
	laneCfg *Lanes,
) {
	// Build the registered-events set once at installer time. The
	// set is closed over by the per-socket OnAny listener below.
	// Membership is a single map lookup — cheap enough to do on
	// every inbound event.
	known := make(map[string]struct{}, len(registrars))
	for _, r := range registrars {
		known[r.Event()] = struct{}{}
	}
	slog.Info("socketio installer ready",
		slog.Any("registered_events", keys(known)),
		logkit.Component("socketio"),
	)

	io.Of("/", nil).On("connection", func(args ...any) {
		var s *socket.Socket
		var laneSet *lanes.Set
		// A panic mid-setup may leave the socket without its auth guard
		// or listeners, so the socket is dropped rather than kept.
		defer func() {
			if r := recover(); r != nil {
				var sid string
				if s != nil {
					sid = string(s.Id())
				}
				logPanic("connection", sid, "connection", r)
				if laneSet != nil {
					laneSet.Close()
				}
				if s != nil {
					s.Disconnect(true)
				}
			}
		}()
		s, ok := args[0].(*socket.Socket)
		if !ok {
			slog.Warn("socketio connection arg not *socket.Socket",
				logkit.Component("socketio"),
			)
			return
		}
		wskit.ConnectionOpened(context.Background(), "websocket")
		// Captured once per connection — closed over by the auth
		// middleware, the disconnect hook, and the NOT_FOUND OnAny
		// listener below.
		socketID := string(s.Id())
		slog.Info("socket connected",
			slog.String("socket_id", socketID),
			logkit.Component("socketio"),
		)

		// Ordered lanes are attached before anything else so no event can
		// bypass them. The set stays gated until setup below completes:
		// events arriving meanwhile wait instead of running against a
		// half-installed middleware and listener set.
		if laneCfg != nil {
			laneSet = attachLanes(s, socketID, laneCfg, errResponder)
			s.On("disconnecting", func(...any) { laneSet.Close() })
		}

		// Connect-time authentication (server-initiated hook). Builds
		// the session from the gateway-injected JWT headers, stores it,
		// and registers with the directed-routing Connection Registry —
		// or disconnects the socket on any invalid/missing header or
		// stale registration. Runs before any inbound event can be
		// processed, so the per-event middleware below always finds a
		// stored session for a valid connection.
		hello.OnConnect(context.Background(), s, sessionStore, register, registerRetryBudget)

		// Permanent per-event authentication guard.
		//
		// Installed via socket.Use so it gates EVERY event listener
		// on this socket — registry-wide application, "secure by
		// default" for future handlers added to the registrars slice.
		//
		// The session was built from the gateway-injected JWT headers
		// and stored at connect time (hello.OnConnect). This guard
		// re-validates that in-memory session — including token
		// expiry — before every inbound event, so a token that expires
		// mid-connection stops being accepted. There is NO Redis read
		// and NO JWT validation here.
		//
		//   - AuthValid → next(nil), the specific listener runs.
		//   - AuthExpiredWithinGrace → the access token expired but is
		//     still within the grace window: notify the client with
		//     auth:access-token:expired and STILL run the listener
		//     (next(nil)); the socket stays connected.
		//   - AuthExpiredOverGrace → the access token expired past the
		//     grace window: notify the client (emitted BEFORE the
		//     disconnect so it actually arrives), then disconnect and
		//     block the listener.
		//   - AuthDenied / AuthInfraError (invalid identity) → disconnect
		//     the socket immediately (silent, no envelope) and block.
		//
		// The next(err) call blocks the listener at the library level;
		// the Socket.IO-internal error packet on the reserved channel is
		// acceptable noise.
		s.Use(func(evtArgs []any, next func(error)) {
			var eventName string
			// Middlewares and OnAny run synchronously on the goroutine
			// dispatching the event, and later middlewares (rate limiter) run
			// inside this one's next(nil) — so this recover also covers
			// them. next is called at most once: only if the panic came
			// before this middleware decided.
			nextCalled := false
			proceed := next
			next = func(err error) {
				nextCalled = true
				proceed(err)
			}
			defer func() {
				if r := recover(); r != nil {
					logPanic("middleware", socketID, eventName, r)
					_ = errResponder.EmitInternalError(context.Background(), socketID)
					if !nextCalled {
						proceed(errMiddlewarePanic)
					}
				}
			}()
			if len(evtArgs) > 0 {
				if name, ok := evtArgs[0].(string); ok {
					eventName = name
					if _, bypass := authBypassEvents[name]; bypass {
						slog.DebugContext(context.Background(), "auth bypass",
							slog.String("socket_id", socketID),
							slog.String("event", name),
							logkit.Component("socketio"),
						)
						next(nil)
						return
					}
				}
			}

			_, result := authValidator.Validate(context.Background(), socketID)
			switch result {
			case socketsession.AuthValid:
				slog.DebugContext(context.Background(), "auth valid",
					slog.String("socket_id", socketID),
					slog.String("event", eventName),
					logkit.Component("socketio"),
				)
				next(nil)
			case socketsession.AuthExpiredWithinGrace:
				// Token expired but within grace — notify, keep the
				// socket, and still process this event.
				slog.InfoContext(context.Background(), "auth token expired (within grace); notifying, processing event",
					slog.String("socket_id", socketID),
					slog.String("event", eventName),
					logkit.Component("socketio"),
				)
				_ = errResponder.EmitAccessTokenExpired(context.Background(), socketID)
				next(nil)
			case socketsession.AuthExpiredOverGrace:
				// Token expired past grace — notify BEFORE disconnecting
				// so the client receives the event, then block.
				slog.InfoContext(context.Background(), "auth token expired (over grace); notifying, disconnecting",
					slog.String("socket_id", socketID),
					slog.String("event", eventName),
					logkit.Component("socketio"),
				)
				_ = errResponder.EmitAccessTokenExpired(context.Background(), socketID)
				s.Disconnect(true)
				next(errAuthBlocked)
			default:
				// Invalid / missing session identity — silent disconnect.
				slog.InfoContext(context.Background(), "auth denied; disconnecting",
					slog.String("socket_id", socketID),
					slog.String("event", eventName),
					logkit.Component("socketio"),
				)
				s.Disconnect(true)
				next(errAuthBlocked)
			}
		})

		// Per-event rate limiter (installed AFTER the auth middleware so
		// only authenticated events are limited). Identity is bound ONCE
		// here from the session the connect hook already stored — never
		// re-read from event payloads. A nil rateLimiter means the feature
		// is disabled → no middleware attached (zero overhead).
		if rateLimiter != nil {
			if sess, found := sessionStore.Get(socketID); found && sess.UserID != "" {
				ip := sess.RealIP
				if ip == "" {
					if hs := s.Handshake(); hs != nil {
						ip = ratelimitmw.ClientIP(hs.Headers)
					}
				}
				ratelimitmw.Attach(s, sess.UserID, ip, rateLimiter)
			} else if rlRejectOnMissingUser {
				// No bound identity (the connect hook should have prevented
				// this) — refuse rather than limit an empty key.
				slog.WarnContext(context.Background(), "ratelimit: missing identity at connect; disconnecting",
					slog.String("socket_id", socketID),
					logkit.Component("socketio"),
				)
				s.Disconnect(true)
			}
		}

		// Permanent: clean up the per-socket session entry when the
		// connection drops. The SocketSessionStore is an in-memory
		// map keyed by socket id — without this cleanup it would
		// grow unbounded (one entry per connection ever made).
		// Stays even after identify/ is removed (real auth will
		// also Set into the store at connect; the disconnect
		// cleanup is reusable across both). socketID is captured
		// at the top of this connection callback (reused here).
		s.On("disconnect", func(reasonArgs ...any) {
			defer func() {
				if r := recover(); r != nil {
					logPanic("disconnect", socketID, "disconnect", r)
				}
			}()
			var reason string
			if len(reasonArgs) > 0 {
				reason = fmt.Sprint(reasonArgs[0])
			}
			wskit.ConnectionClosed(context.Background(), reason)
			slog.InfoContext(context.Background(), "socket disconnected",
				slog.String("socket_id", socketID),
				slog.String("reason", reason),
				logkit.Component("socketio"),
			)

			// ORDERING IS LOAD-BEARING. Handle reads the session
			// from the store and captures its fields into the
			// gRPC closure's locals. If sessionStore.Delete were
			// to run first, Handle's Get would return
			// (zero, false) and the cleanup would silently
			// no-op — no deregister, no device-offline publish.
			// Keep Handle ABOVE Delete. A panic in Handle must not
			// skip Delete (the store would leak the entry).
			func() {
				defer func() {
					if r := recover(); r != nil {
						logPanic("disconnect", socketID, "disconnect", r)
					}
				}()
				disconnectHandler.Handle(socketID)
			}()
			sessionStore.Delete(socketID)
		})

		for _, r := range registrars {
			slog.DebugContext(context.Background(), "registrar bound",
				slog.String("socket_id", socketID),
				slog.String("event", r.Event()),
				logkit.Component("socketio"),
			)
			r.Bind(s)
			protectListeners(s, r.Event(), socketID, errResponder)
		}

		// NOT_FOUND hook. OnAny fires for every inbound event on
		// this socket, including ones handled by a specific listener
		// — we filter to the unknown ones. zishang520/socket.io's
		// OnAny puts the event name as the first arg, matching
		// Node.js Socket.IO semantics. (Reusing the socketID
		// captured above for the disconnect hook.)
		s.OnAny(func(evtArgs ...any) {
			// Runs before the event's own listener on the same packet
			// goroutine; a recovered panic is logged only, and the event
			// still dispatches normally.
			defer func() {
				if r := recover(); r != nil {
					var name string
					if len(evtArgs) > 0 {
						name, _ = evtArgs[0].(string)
					}
					logPanic("onany", socketID, name, r)
				}
			}()
			if len(evtArgs) == 0 {
				slog.DebugContext(context.Background(), "OnAny empty args",
					slog.String("socket_id", socketID),
					logkit.Component("socketio"),
				)
				return
			}
			eventName, ok := evtArgs[0].(string)
			if !ok {
				slog.WarnContext(context.Background(), "OnAny non-string event name",
					slog.String("socket_id", socketID),
					slog.Any("raw", evtArgs[0]),
					logkit.Component("socketio"),
				)
				return
			}
			if _, isKnown := known[eventName]; isKnown {
				slog.DebugContext(context.Background(), "event received",
					slog.String("socket_id", socketID),
					slog.String("event", eventName),
					logkit.Component("socketio"),
				)
				return
			}
			slog.InfoContext(context.Background(), "unknown event",
				slog.String("socket_id", socketID),
				slog.String("event", eventName),
				logkit.Component("socketio"),
			)
			_ = errResponder.EmitNotFound(context.Background(), socketID)
		})

		if laneSet != nil {
			if s.Connected() {
				laneSet.Open()
			} else {
				laneSet.Close()
			}
		}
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
