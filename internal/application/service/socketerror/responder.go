// Package socketerror is the application-layer implementation of
// socketio.SocketErrorResponder. Composes the existing single-socket
// emit primitive (dispatcher.Dispatcher.EmitLocal) so the responder is the
// SOLE construction site for every error envelope sent to a socket.
//
// Four public methods (EmitBadRequest / EmitInternalError /
// EmitNotFound / EmitAccessDenied) route through one private emit
// helper. The helper is the only place in the codebase that builds
// an error frame — and it builds it via the canonical
// response.Error(eventName, ErrorPayload) factory, so the OUTER
// wire shape ({event, status, data}) is identical to a success
// frame; only the `data` content differs (typed ErrorPayload vs
// success-body struct).
//
// Security boundary (preserved from the previous empty-{} shape):
//
//   - Each public method takes NO data parameter. It picks one of
//     the package-var ErrorPayload constants in domain/response and
//     hands it to the private emit helper.
//   - The ErrorPayload's Code + Message are constants per error
//     event — no dynamic per-call content can be injected.
//   - Details is omitted by every caller today (the field is
//     omitempty + the constants never set it).
//
// So callers still cannot leak per-call data onto the wire; the
// structural guarantee just moves from "the factory has no data
// argument" to "the methods have no data argument + the constants
// are immutable".
//
// Onion: depends on the domain interface (SocketErrorResponder),
// the canonical response builder + ErrorPayload constants
// (domain/response + application/response), the domain event-name
// constants, and the application Emitter port. No infrastructure
// imports.
package socketerror

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
)

// Service implements socketio.SocketErrorResponder. Stateless once
// constructed; safe for concurrent use across goroutines.
type Service struct {
	dispatch dispatcher.Dispatcher
}

// NewService wires the responder from its single dependency.
func NewService(dispatch dispatcher.Dispatcher) *Service {
	return &Service{dispatch: dispatch}
}

// EmitBadRequest emits the BAD_REQUEST event with the typed
// ErrBadRequest payload. Used by every "client did something wrong"
// path — decode failure, validation failure, unsupported chat type,
// self-lookup attempt on GET_USER_DEVICES, etc.
//
// Always records a Warn into the process OpenTelemetry slog pipeline
// (socket_id only — never field-level validation text on the wire;
// callers that hold a validation err SHOULD log it themselves before
// calling this so the reason is searchable server-side).
func (s *Service) EmitBadRequest(ctx context.Context, socketID string) error {
	slog.WarnContext(ctx, "socket BAD_REQUEST",
		slog.String("event", event.BadRequest),
		slog.String("socket_id", socketID),
		logkit.Component("socketerror"),
	)
	return s.emit(ctx, socketID, event.BadRequest, domainresponse.ErrBadRequest)
}

// EmitInternalError emits the INTERNAL_SERVER_ERROR event with the
// typed ErrInternalServerError payload. Used by the
// WithErrorRecovery wrapper on panic / unexpected non-nil return,
// and by use cases that hit infrastructure failures (Redis, gRPC,
// Kafka).
func (s *Service) EmitInternalError(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.InternalServerError, domainresponse.ErrInternalServerError)
}

// EmitNotFound emits the NOT_FOUND event with the typed ErrNotFound
// payload. Used by the dispatcher's unknown-event hook (the
// catch-all OnAny listener in handler.Install).
func (s *Service) EmitNotFound(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.NotFound, domainresponse.ErrNotFound)
}

// EmitAccessDenied emits the ACCESS_DENIED event with the typed
// ErrAccessDenied payload. Used by the authentication middleware
// when the socket's session is missing, mismatched, or revoked, and
// by the admin-gated GET_MY_FULL_DEVICES handler on non-admin
// requests. The CATEGORICAL signal (Code) is the same regardless of
// underlying cause — the client never learns which (missing vs
// revoked vs role-failure) caused the denial.
func (s *Service) EmitAccessDenied(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.AccessDenied, domainresponse.ErrAccessDenied)
}

// EmitAccessTokenExpired emits the auth:access-token:expired event with
// the typed ErrAccessTokenExpired payload. Emitted by the per-event auth
// guard whenever the socket's access token has passed its expiry — in
// BOTH grace tiers. Within the grace window it is a pure notification
// (the inner handler still runs); past the window the middleware
// disconnects the socket after this emit. Same no-per-call-data
// discipline as the other four methods.
func (s *Service) EmitAccessTokenExpired(ctx context.Context, socketID string) error {
	return s.emit(ctx, socketID, event.AccessTokenExpired, domainresponse.ErrAccessTokenExpired)
}

// emit is the single point through which all error responses flow.
// Private — guarantees no caller from outside this package can
// supply an arbitrary event name OR an arbitrary payload. The four
// public methods above are the entire API surface; each is
// hard-wired to ONE event name + ONE ErrorPayload constant.
//
// The envelope is built via the project's canonical response.Error
// builder, producing ResponsePayload[ErrorPayload]:
//
//	{
//	  "event":  "<eventName>",
//	  "status": "error",
//	  "data":   { "code": "...", "message": "..." }
//	}
//
// SAME outer shape as response.Success — clients parse one envelope
// for everything.
func (s *Service) emit(
	ctx context.Context,
	socketID, eventName string,
	payload domainresponse.ErrorPayload,
) error {
	envelope := response.Error(eventName, payload)
	return s.dispatch.EmitLocal(ctx, socketID, envelope)
}

// Compile-time assertion: Service satisfies the domain interface.
var _ domainsocketio.SocketErrorResponder = (*Service)(nil)
