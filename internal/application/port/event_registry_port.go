package port

import "context"

// EventHandler is the canonical signature every inbound event handler must
// match. Returning a non-nil error signals the framework to log/route the
// failure; the connection itself is not implicitly closed — handlers in
// charge of the protocol decide that explicitly.
type EventHandler func(ctx context.Context, conn Connection, payload []byte) error

// EventMiddleware wraps a handler with cross-cutting concerns (rate limit,
// validation, tracing). It is composed in registration order: the first
// middleware sees the request first.
type EventMiddleware func(EventHandler) EventHandler

// UnknownEventPolicy controls what Dispatch does when no handler is
// registered for an event name.
type UnknownEventPolicy int

const (
	// UnknownEventDrop silently ignores unknown events.
	UnknownEventDrop UnknownEventPolicy = iota
	// UnknownEventError returns ErrUnknownEvent so the caller can decide.
	UnknownEventError
	// UnknownEventDefault routes to the default handler if one was set.
	UnknownEventDefault
)

// EventRegistry maintains the inbound event handler table. It exists so
// feature modules can register their handlers at startup without touching
// the WS transport core.
type EventRegistry interface {
	// On registers handler under the given event name. Re-registering an
	// event replaces the previous handler.
	On(event string, handler EventHandler, middlewares ...EventMiddleware)

	// Use installs middleware that runs for every event, ahead of any
	// per-event middleware.
	Use(middlewares ...EventMiddleware)

	// Default sets the fallback handler used when UnknownEventPolicy is
	// UnknownEventDefault.
	Default(handler EventHandler)

	// Policy configures the unknown-event behaviour.
	Policy(p UnknownEventPolicy)

	// Dispatch routes an inbound event to its handler.
	Dispatch(ctx context.Context, conn Connection, event string, payload []byte) error
}
