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

	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/application/socketsession"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
	// TODO(cleanup): temporary HELLO handshake feature — remove with the hello package.
	"github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/hello"
	// TODO(cleanup): temporary IDENTIFY handshake feature — remove with the identify package.
	"github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/identify"
)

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
	// TODO(cleanup): temporary IDENTIFY handler — remove this parameter
	// when the identify package is deleted. sessionStore (above)
	// stays — its disconnect cleanup is permanent infrastructure.
	identifyHandler *identify.Handler,
) {
	// Build the registered-events set once at installer time. The
	// set is closed over by the per-socket OnAny listener below.
	// Membership is a single map lookup — cheap enough to do on
	// every inbound event.
	known := make(map[string]struct{}, len(registrars))
	for _, r := range registrars {
		known[r.Event()] = struct{}{}
	}

	io.Of("/", nil).On("connection", func(args ...any) {
		s, ok := args[0].(*socket.Socket)
		if !ok {
			return
		}
		// TODO(cleanup): temporary HELLO handshake — remove with the hello package.
		hello.OnConnect(context.Background(), s)
		// TODO(cleanup): temporary IDENTIFY handshake — remove with the identify package.
		identifyHandler.OnConnect(context.Background(), s)

		// Permanent: clean up the per-socket session entry when the
		// connection drops. The SocketSessionStore is an in-memory
		// map keyed by socket id — without this cleanup it would
		// grow unbounded (one entry per connection ever made).
		// Stays even after identify/ is removed (real auth will
		// also Set into the store at connect; the disconnect
		// cleanup is reusable across both).
		socketID := string(s.Id())
		s.On("disconnect", func(_ ...any) {
			sessionStore.Delete(socketID)
		})

		for _, r := range registrars {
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
				return
			}
			eventName, ok := evtArgs[0].(string)
			if !ok {
				return
			}
			if _, known := known[eventName]; known {
				return
			}
			// TODO(observability): log unknown-event hit at DEBUG
			// (event name, socket id) so chronic client-side typos
			// or version-skew are visible without leaking detail.
			_ = errResponder.EmitNotFound(context.Background(), socketID)
		})
	})
}
