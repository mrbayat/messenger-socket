// Package uuid is the infrastructure adapter for server-side
// message identifier generation. The current generator emits UUIDv7
// (RFC 9562) — time-ordered, k-sortable, B-tree-friendly identifiers
// whose first 48 bits are the Unix epoch millisecond at generation.
//
// Why UUIDv7 vs alternatives:
//   - Time-ordered prefix → sequential database inserts, hot index
//     pages stay localised. UUIDv4 has the same width but is random
//     — index inserts scatter and the B-tree fan-out is bad.
//   - K-sortable → two messages produced 1ms apart sort by id alone,
//     no need to read a separate timestamp column for ordering.
//   - RFC 9562 standard (May 2024). Not a vendor extension.
//
// The implementation wraps google/uuid v1.6.0+ which added NewV7().
package uuid

import (
	"fmt"

	"github.com/google/uuid"

	routingport "socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// UUIDv7Generator implements directmessage.MessageIDGenerator
// using google/uuid's NewV7. Stateless; safe for concurrent use.
type UUIDv7Generator struct{}

// NewV7Generator constructs the generator. Returns the concrete
// type so Wire can bind it to the domain interface via wire.Bind.
func NewV7Generator() *UUIDv7Generator {
	return &UUIDv7Generator{}
}

// NewMessageID produces one UUIDv7 string in the canonical
// 8-4-4-4-12 hex form. Panics on error — see below.
//
// Why panic on error: uuid.NewV7 fails only when crypto/rand is
// non-functional, which means the entropy source itself is broken.
// A process that can't read random bytes cannot meaningfully
// continue — emitting an empty messageId would create a
// downstream data-integrity problem (database id collisions,
// untraceable acks, broken correlation with clientMessageId).
// Surfacing the failure immediately via panic lets the supervisor
// restart the pod; the alternative silently corrupts the system.
//
// The interface keeps a clean string-only return so callers don't
// have to thread an "impossible" error through every layer. This
// is the same tradeoff stdlib makes for rand.Read variants used
// inside critical primitives.
func (*UUIDv7Generator) NewMessageID() string {
	id, err := uuid.NewV7()
	if err != nil {
		panic(fmt.Sprintf("uuid v7 generation failed: %v", err))
	}
	return id.String()
}

// NewCallRoomID produces one UUIDv7 string for a call room. Same
// generator + same panic-on-entropy-failure rationale as
// NewMessageID (see above); a distinct method name lets the call
// domain depend on call.CallRoomIDGenerator without coupling to the
// message-id vocabulary.
func (g *UUIDv7Generator) NewCallRoomID() string {
	return g.NewMessageID()
}

// NewBootstrapSessionID produces one UUIDv7 string for a device
// bootstrap-sync session. Same generator + same panic-on-entropy-
// failure rationale as NewMessageID (see above); a distinct method
// name lets the devicebootstrap domain depend on its own
// SessionIDGenerator without coupling to the message-id vocabulary.
func (g *UUIDv7Generator) NewBootstrapSessionID() string {
	return g.NewMessageID()
}

// NewTraceID produces a correlation id for directed-routing envelopes.
// Same generator as NewMessageID (UUIDv7); distinct method so
// application/routing/port.IDGenerator can bind without coupling to
// the message-id vocabulary.
func (g *UUIDv7Generator) NewTraceID() string {
	return g.NewMessageID()
}

// Compile-time assertions that UUIDv7Generator satisfies the domain
// interfaces. Catches accidental breaking changes to either side at
// build time, not at DI resolution time.
var (
	_ directmessage.MessageIDGenerator = (*UUIDv7Generator)(nil)
	_ call.CallRoomIDGenerator         = (*UUIDv7Generator)(nil)
	_ routingport.IDGenerator          = (*UUIDv7Generator)(nil)
)
