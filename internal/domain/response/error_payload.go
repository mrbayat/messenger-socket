package response

// ErrorPayload is the canonical body of every server→client error
// frame. It rides INSIDE the ResponsePayload[ErrorPayload] envelope,
// so the OUTER shape of an error frame is identical to a success
// frame ({event, status, data}); only the `data` content differs.
//
// Wire shape (inside data):
//
//	{
//	  "code":    "BAD_REQUEST" | "ACCESS_DENIED" | ...,
//	  "message": "<generic, constant per code>",
//	  "details": { ... }   // optional; omitted today across all callers
//	}
//
// Security boundary preserved: every Code is a fixed enum value
// (mirroring the event name) and every Message is a constant string
// per code. NEITHER carries dynamic per-call content. Details is
// `omitempty`, and the responder methods don't accept a details
// parameter — the no-leakage discipline is structural, just like
// the prior empty-{} envelope:
//
//   - Before: the factory had no data parameter → callers couldn't
//     leak dynamic data into the wire frame.
//   - Now: the responder's public methods take no payload parameter
//     → each method is hard-wired to one ErrorPayload constant in
//     this file, and callers still can't pass dynamic data through.
//
// Adding a new error event is one new ErrorPayload var here + one
// new public method on the SocketErrorResponder + one new event-name
// constant. Each ErrorPayload is package-level immutable in
// practice (Go has no struct-typed `const`; vars work because no
// code ever mutates them).
type ErrorPayload struct {
	// Code is a stable, client-facing identifier mirroring the
	// outbound event name. Clients switch on Code, not Message.
	// Do not localise; do not include numeric IDs.
	Code string `json:"code"`

	// Message is a generic, human-readable description of the
	// category. Constant per Code. MUST NOT carry dynamic content
	// (no field names, no validation specifics, no internal error
	// strings) — that's the security-boundary preservation point.
	Message string `json:"message"`

	// Details is an OPTIONAL per-code structured supplement. Omitted
	// from the wire when nil. Today every standard error
	// (BadRequest/AccessDenied/InternalServerError/NotFound) emits
	// without details; if a future event needs client-facing field-
	// level info, populate this — but never with internal trace
	// data, never with raw exception messages.
	Details map[string]any `json:"details,omitempty"`
}

// Standard error-payload constants. Each maps one-to-one to an
// outbound event-name constant in internal/domain/event. The
// responder is the SOLE caller; the constants are exported so tests
// (or other internal observability tooling) can compare against
// them by value.
//
// var, not const: Go has no struct-typed const. These are effectively
// immutable — no code in the codebase mutates them.
var (
	// ErrBadRequest is the standard payload for the BAD_REQUEST
	// event (client sent something structurally / semantically
	// invalid).
	ErrBadRequest = ErrorPayload{
		Code:    "BAD_REQUEST",
		Message: "The request was invalid.",
	}

	// ErrAccessDenied is the standard payload for the
	// ACCESS_DENIED event (authentication/authorization failure;
	// see SocketErrorResponder.EmitAccessDenied for the policy).
	ErrAccessDenied = ErrorPayload{
		Code:    "ACCESS_DENIED",
		Message: "You do not have permission to perform this action.",
	}

	// ErrInternalServerError is the standard payload for the
	// INTERNAL_SERVER_ERROR event (panic, infra failure, gRPC /
	// Redis / Kafka outage). The generic message preserves the
	// no-internals discipline; observability owns the real detail.
	ErrInternalServerError = ErrorPayload{
		Code:    "INTERNAL_SERVER_ERROR",
		Message: "An unexpected error occurred.",
	}

	// ErrNotFound is the standard payload for the NOT_FOUND event
	// (dispatcher's catch-all for unknown inbound event names).
	ErrNotFound = ErrorPayload{
		Code:    "NOT_FOUND",
		Message: "The requested event is not registered.",
	}

	// ErrAccessTokenExpired is the standard payload for the
	// auth:access-token:expired event (the socket's access token has
	// passed its expiry; see SocketErrorResponder.EmitAccessTokenExpired).
	ErrAccessTokenExpired = ErrorPayload{
		Code:    "ACCESS_TOKEN_EXPIRED",
		Message: "Your access token has expired.",
	}
)
