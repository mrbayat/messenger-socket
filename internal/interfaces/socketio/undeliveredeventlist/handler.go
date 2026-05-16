// Package undeliveredeventlist is the PLACEHOLDER handler for the
// "undelivered:event:list" client→server event. Today the handler
// responds with an empty array; the real undelivered-events
// synchronization (fetch the events a user missed while offline)
// lands in a future phase. The wiring around the body —
// authentication via the s.Use middleware, registration via the
// Registrar slice, the standardized response shape — is permanent
// and production-correct. Only the body is a placeholder.
//
// Removability / replaceability:
//   - Deleting this package directory + the provideRegistrars
//     param + the handlersSet entry = feature gone.
//   - When the real fetch lands, replace the body (and add a
//     repository dependency) without changing constants,
//     registration, or wire shape.
//
// Auth: this handler is a regular registered event handler. The
// auth middleware (s.Use in registrar.go) gates EVERY non-allow-
// listed event before the listener runs, so by the time
// handle() executes the socket's session has been validated
// against Redis. No per-handler auth wrapping needed —
// "secure by default" for every registrar entry.
//
// TODO(cleanup): remove this package when the real undelivered-
// events feature replaces it, OR remove the placeholder body and
// inject the real repository when the future phase lands. Either
// way, the event-name constants and the wire shape stay.
package undeliveredeventlist

import (
	"context"

	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
	socketiohandler "github.com/matfa/api-gateway-websocket/internal/interfaces/socketio/handler"
)

// Event-name constants. LOCAL to this package — matches the
// temporary-feature pattern (identify/, hello/) and means deleting
// this package deletes the constants instead of polluting the
// permanent constants file.
//
// Values are the LITERAL lowercase colon-delimited strings exactly
// as the client emits them. Many cross-service events in this
// gateway use the same colon form (user:presence:update,
// group:user:self:remove, etc.) — not normalised to SCREAMING_CASE.
const (
	// EventUndeliveredEventList is the inbound client-emitted
	// event. No payload — the request is the bare event itself.
	EventUndeliveredEventList = "undelivered:event:list"

	// EventUndeliveredEventAck is the outbound server response.
	// Wire shape: { event, status:"success", data:[] }. The
	// payload.event field is what clients dispatch on over the
	// standard "message" Socket.IO channel.
	EventUndeliveredEventAck = "undelivered:event:ack"
)

// ackEnvelope is the wire shape for the outbound frame. Same
// top-level fields as the project's standard
// response.ResponsePayload[T] envelope — { event, status, data } —
// but WITHOUT json:"data,omitempty".
//
// Why local: the standard envelope's omitempty pragma suppresses
// empty slices on the wire (encoding/json treats both nil slices
// and zero-length non-nil slices as "empty"). The spec for this
// event REQUIRES the literal `data: []` on the wire so the client
// can iterate unconditionally — null-or-missing would break that.
// A local envelope without omitempty preserves the spec'd shape;
// the top-level field set still matches every other server→client
// frame, so client-side payload.event dispatch works the same.
//
// When the real fetch lands, the Data field's type becomes the
// concrete undelivered-event slice — the wire shape stays
// identical and the omitempty issue goes away (a non-empty array
// is never suppressed).
type ackEnvelope struct {
	Event  string `json:"event"`
	Status string `json:"status"`
	Data   []any  `json:"data"`
}

// Handler implements handler.Registrar for the
// "undelivered:event:list" event. Stateless beyond its two
// injected dependencies; safe for concurrent use across connected
// sockets.
//
// Dependencies:
//   - emit   — port.Emitter for the single-socket EmitToSocket
//              call (the standard server→client primitive on the
//              "message" channel).
//   - errors — SocketErrorResponder for the WithErrorRecovery
//              wrapper at Bind time. The handler body never calls
//              EmitInternalError directly; the wrapper does it on
//              panic / non-nil return.
type Handler struct {
	emit   port.Emitter
	errors domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from its two dependencies. No
// repository, no store — the placeholder body has no read source.
// When the real fetch lands, this constructor grows one
// dependency (the undelivered-events repository); nothing else
// changes.
func NewHandler(
	emit port.Emitter,
	errors domainsocketio.SocketErrorResponder,
) *Handler {
	return &Handler{emit: emit, errors: errors}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return EventUndeliveredEventList }

// Bind installs the listener on s. Wrapped by WithErrorRecovery
// so any panic or unexpected non-nil return surfaces as
// INTERNAL_SERVER_ERROR via the standardized error responder.
//
// Auth gating is handled by the s.Use middleware in
// registrar.go — installed once per socket at connect time. By
// the time this listener fires, the socket's session has been
// validated against Redis on THIS event. No per-handler auth
// wrapping is needed.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wrapped(context.Background(), socketID, args)
	})
}

// handle is the inner handler body.
//
// PLACEHOLDER: always responds with an empty array. The args
// slice is intentionally ignored — the event has NO input
// payload by design (the spec is explicit).
//
// Returns nil on a successful emit. A non-nil emit error surfaces
// via the wrapper as INTERNAL_SERVER_ERROR; the client retries
// the request.
func (h *Handler) handle(ctx context.Context, socketID string, _ []any) error {
	// TODO(observability): increment an
	// "undelivered_event_list_called" counter so usage of this
	// temporary endpoint is visible in metrics.

	// TODO: replace the empty slice below with the real fetch
	// when the undelivered-events synchronization phase lands.
	// Steps then:
	//   1. Inject an UndeliveredEventRepository dependency.
	//   2. Look up the authenticated user via h.sessions.Get
	//      (after injecting the SocketSessionStore — same
	//      pattern every other handler uses).
	//   3. Replace `[]any{}` with the typed slice returned by
	//      the repository.
	// Everything else — constants, registration, envelope shape —
	// stays.
	//
	// CRITICAL: the slice MUST be non-nil. A nil slice marshals
	// to `null` in Go's encoding/json; the spec requires the
	// literal `[]`. `[]any{}` (empty composite literal) is
	// non-nil and marshals as `[]`.
	envelope := ackEnvelope{
		Event:  EventUndeliveredEventAck,
		Status: "success",
		Data:   []any{},
	}

	// Single-socket emit to the originator. NOT a room broadcast
	// — this is a request/response, not a fan-out.
	return h.emit.EmitToSocket(ctx, socketID, envelope)
}
