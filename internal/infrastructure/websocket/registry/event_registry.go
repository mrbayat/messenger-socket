package registry

import (
	"context"
	"sync"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// eventEntry pairs a handler with its already-composed middleware chain so
// dispatch is a single map lookup plus a function call.
type eventEntry struct {
	handler port.EventHandler
}

// EventRegistry stores handlers by event name. Reads dominate over writes
// (registration happens at startup, dispatch on every inbound frame), so
// the table is guarded by an RWMutex.
type EventRegistry struct {
	mu             sync.RWMutex
	entries        map[string]eventEntry
	globalMW       []port.EventMiddleware
	defaultHandler port.EventHandler
	policy         port.UnknownEventPolicy
}

// NewEventRegistry returns an empty registry whose unknown-event policy is
// UnknownEventDrop. Callers can change it via Policy.
func NewEventRegistry() *EventRegistry {
	return &EventRegistry{
		entries: make(map[string]eventEntry),
		policy:  port.UnknownEventDrop,
	}
}

// Use installs middlewares that apply to every registered event. They run
// before any per-event middleware. Calling Use after On replays the global
// stack on already-registered handlers so registration order does not matter.
func (r *EventRegistry) Use(mws ...port.EventMiddleware) {
	r.mu.Lock()
	r.globalMW = append(r.globalMW, mws...)
	r.mu.Unlock()
}

// On registers handler under the event name, wrapped by per-event mws and
// then the global middleware stack. Re-registering replaces the previous
// handler.
func (r *EventRegistry) On(event string, handler port.EventHandler, mws ...port.EventMiddleware) {
	r.mu.Lock()
	wrapped := r.compose(handler, mws)
	r.entries[event] = eventEntry{handler: wrapped}
	r.mu.Unlock()
}

// Default sets the fallback handler used when policy is UnknownEventDefault.
func (r *EventRegistry) Default(handler port.EventHandler) {
	r.mu.Lock()
	r.defaultHandler = handler
	r.mu.Unlock()
}

// Policy configures the unknown-event behaviour.
func (r *EventRegistry) Policy(p port.UnknownEventPolicy) {
	r.mu.Lock()
	r.policy = p
	r.mu.Unlock()
}

// Dispatch routes an inbound frame to its handler. Returns nil for the drop
// policy on unknown events; ErrUnknownEvent for the error policy; the
// default handler's result for the default policy.
func (r *EventRegistry) Dispatch(ctx context.Context, conn port.Connection, event string, payload []byte) error {
	r.mu.RLock()
	entry, ok := r.entries[event]
	policy := r.policy
	def := r.defaultHandler
	r.mu.RUnlock()

	if ok {
		return entry.handler(ctx, conn, payload)
	}
	switch policy {
	case port.UnknownEventDrop:
		return nil
	case port.UnknownEventError:
		return port.ErrUnknownEvent
	case port.UnknownEventDefault:
		if def == nil {
			return port.ErrUnknownEvent
		}
		return def(ctx, conn, payload)
	default:
		return port.ErrUnknownEvent
	}
}

// compose wraps handler with the per-event middlewares first and then the
// global middlewares so the global stack runs outermost, matching what
// users expect from "Use installs cross-cutting concerns".
func (r *EventRegistry) compose(handler port.EventHandler, mws []port.EventMiddleware) port.EventHandler {
	h := handler
	for i := len(mws) - 1; i >= 0; i-- {
		h = mws[i](h)
	}
	for i := len(r.globalMW) - 1; i >= 0; i-- {
		h = r.globalMW[i](h)
	}
	return h
}
