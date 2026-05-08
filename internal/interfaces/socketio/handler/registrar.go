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
package handler

import (
	"github.com/zishang520/socket.io/v2/socket"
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
// namespace and, on each new connection, asks every Registrar to bind
// itself to the fresh socket. One installer call wires the entire event
// surface; new handlers get installed automatically as they are added to
// the registrars slice.
func Install(io *socket.Server, registrars []Registrar) {
	io.Of("/", nil).On("connection", func(args ...any) {
		s, ok := args[0].(*socket.Socket)
		if !ok {
			return
		}
		for _, r := range registrars {
			r.Bind(s)
		}
	})
}
