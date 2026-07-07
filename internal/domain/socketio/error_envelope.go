// Package socketio holds cross-cutting domain types for the Socket.IO
// surface that don't belong to any single feature (chat, presence,
// typing, direct-message, …). Pure Go — no infrastructure imports.
//
// ERROR-RESPONSE CONTRACT:
//
//	Every server→client error frame is the same canonical
//	envelope as every success frame —
//	response.ResponsePayload[response.ErrorPayload]:
//
//	    { "event": "<EVENT>", "status": "error",
//	      "data":  { "code": "...", "message": "..." } }
//
//	Construction is centralised in
//	internal/application/service/socketerror.Service via the
//	SocketErrorResponder interface below. The responder takes no
//	per-call data argument; each public method is hard-wired to one
//	ErrorPayload constant from internal/domain/response. The
//	no-leakage discipline (no field-level validation detail, no
//	internal error strings, no stack traces on the wire) is
//	structurally preserved by the API surface, not by a separate
//	envelope type.
//
//	Historical note: this package previously defined a bespoke
//	SocketErrorEnvelope shape with `data: map[string]any` always
//	empty. It was replaced by the canonical ResponsePayload +
//	typed ErrorPayload so success and error frames share the
//	identical outer wire shape; clients parse one envelope for
//	everything.
package socketio

import "context"

// SocketErrorResponder emits standardized error responses over
// WebSocket. All errors share the canonical
// response.ResponsePayload[response.ErrorPayload] shape — same outer
// {event, status, data} as success frames; only the typed `data`
// (an ErrorPayload with code + generic message) differs.
//
// Four methods, one per categorical event:
//
//   - EmitBadRequest      — client's fault (decode failure, invalid
//                           input, unsupported value, self-lookup,
//                           etc.)
//   - EmitInternalError   — server's fault (panic, infra outage,
//                           Kafka failure, gRPC failure)
//   - EmitNotFound        — dispatcher could not route the event
//                           (no handler registered for the inbound
//                           event name)
//   - EmitAccessDenied    — authentication / authorization check
//                           failed (missing / mismatched / revoked
//                           session, missing required role); the
//                           inner handler did not run
//   - EmitAccessTokenExpired — the socket's access token has passed
//                           its expiry. Unlike the others this is NOT
//                           always fatal: within the configured grace
//                           window it is a pure notification and the
//                           event still runs; past the window the
//                           middleware disconnects after emitting.
//
// Explicit methods instead of one generic Emit(ctx, sid, code) so call
// sites self-document the category and the ErrorPayload is chosen
// INSIDE the responder package (not passed in). Adding another event
// (RATE_LIMITED, UNAUTHORIZED, …) is a new method on this interface +
// a new ErrorPayload var in domain/response — small, safe, additive.
type SocketErrorResponder interface {
	EmitBadRequest(ctx context.Context, socketID string) error
	EmitInternalError(ctx context.Context, socketID string) error
	EmitNotFound(ctx context.Context, socketID string) error
	EmitAccessDenied(ctx context.Context, socketID string) error
	EmitAccessTokenExpired(ctx context.Context, socketID string) error
}
