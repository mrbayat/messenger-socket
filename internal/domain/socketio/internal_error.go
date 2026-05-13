// Package socketio holds cross-cutting domain types for the Socket.IO
// surface that don't belong to any single feature (chat, presence,
// typing, direct-message, …). Pure Go — no infrastructure imports.
//
// First and only resident today: the INTERNAL_SERVER_ERROR contract.
// Future cross-cutting socket-level concerns (rate-limit response,
// auth-required response, etc.) would slot in alongside it.
package socketio

import "context"

// InternalServerErrorEvent is the (intentionally empty) data block
// inside the INTERNAL_SERVER_ERROR envelope. Empty by design — we do
// NOT leak internal failure detail to clients. The client's only
// valid action is to retry; any stack trace, error message, or
// classification belongs in server-side logs/metrics, not on the
// wire.
type InternalServerErrorEvent struct{}

// InternalErrorEnvelope is the wire-level envelope for the
// INTERNAL_SERVER_ERROR event. Structurally parallel to the
// success and validation-error envelopes used elsewhere — same
// {event, status, ...} top-level discriminator, payload key is
// `data` carrying the empty object. The client routes on `event`;
// `status` is `"error"` to match the validation-error envelope.
type InternalErrorEnvelope struct {
	Event  string                   `json:"event"`  // EventInternalServerError
	Status string                   `json:"status"` // always "error"
	Data   InternalServerErrorEvent `json:"data"`   // always {}
}

// InternalErrorResponder emits INTERNAL_SERVER_ERROR to a single
// socket when the gateway hits an unexpected failure. Used by the
// global handler-recovery wrapper (WithErrorRecovery). Not intended
// for normal control-flow failures — those have their own response
// shapes and code paths.
//
// One method, one responsibility: hand-off the empty envelope to
// the single specified socket. The implementation composes the
// existing single-socket emit primitive (port.Emitter.EmitToSocket).
// Defining it as its own interface keeps call sites
// self-documenting: `responder.EmitInternalError(...)` reads
// unambiguously vs. `emitter.EmitToSocket(socketID, manuallyBuiltEnvelope)`.
type InternalErrorResponder interface {
	// EmitInternalError sends the empty INTERNAL_SERVER_ERROR
	// envelope to socketID. Best-effort: a failure here (e.g.,
	// socket already disconnected) is returned for upstream
	// logging, NOT recovered further — compounding the failure
	// helps nobody.
	EmitInternalError(ctx context.Context, socketID string) error
}
