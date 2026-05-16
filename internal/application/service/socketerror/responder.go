// Package socketerror is the application-layer implementation of
// socketio.SocketErrorResponder. Composes the existing single-socket
// emit primitive (port.Emitter.EmitToSocket) so the responder is the
// SOLE construction site for every error envelope sent to a socket.
//
// Three public methods (EmitBadRequest / EmitInternalError /
// EmitNotFound) route through one private emit helper — that helper
// is the only place in the codebase that calls
// NewSocketErrorEnvelope. Keeping it private means no caller can
// pass an arbitrary event name from outside this package.
//
// Onion: depends on the domain interface (SocketErrorResponder), the
// domain factory (NewSocketErrorEnvelope), the domain event
// constants (BadRequest / InternalServerError / NotFound), and the
// application Emitter port. No infrastructure imports.
package socketerror

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
)

// Service implements socketio.SocketErrorResponder. Stateless once
// constructed; safe for concurrent use across goroutines.
type Service struct {
	emitter port.Emitter
}

// NewService wires the responder from its single dependency.
func NewService(emitter port.Emitter) *Service {
	return &Service{emitter: emitter}
}

// EmitBadRequest emits the BAD_REQUEST event with the empty data
// envelope. Used by every "client did something wrong" path —
// decode failure, validation failure, unsupported chat type, etc.
func (s *Service) EmitBadRequest(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.BadRequest)
}

// EmitInternalError emits the INTERNAL_SERVER_ERROR event with the
// empty data envelope. Used by the WithErrorRecovery wrapper on
// panic / unexpected non-nil return, and by use cases that hit
// infrastructure failures (Redis, gRPC, outbox).
func (s *Service) EmitInternalError(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.InternalServerError)
}

// EmitNotFound emits the NOT_FOUND event with the empty data
// envelope. Used by the dispatcher's unknown-event hook (the
// catch-all OnAny listener in handler.Install).
func (s *Service) EmitNotFound(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.NotFound)
}

// EmitAccessDenied emits the ACCESS_DENIED event with the empty
// data envelope. Used by the authentication middleware when the
// socket's session is missing, mismatched, or revoked. The empty
// data is the security boundary — the client never learns which
// of those three caused the denial.
func (s *Service) EmitAccessDenied(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.AccessDenied)
}

// emit is the single point through which all error responses flow.
// Private — guarantees no caller from outside this package can
// supply an arbitrary event name. The envelope is built via the
// domain factory (the only allowed constructor); the caller's
// choice of public method picks one of the three event-name
// constants, the factory pins data = {}.
func (s *Service) emit(ctx context.Context, socketID, eventName string) error {
	envelope := domainsocketio.NewSocketErrorEnvelope(eventName)
	return s.emitter.EmitToSocket(ctx, socketID, envelope)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ domainsocketio.SocketErrorResponder = (*Service)(nil)
