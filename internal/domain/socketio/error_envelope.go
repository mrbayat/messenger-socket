// Package socketio holds cross-cutting domain types for the Socket.IO
// surface that don't belong to any single feature (chat, presence,
// typing, direct-message, …). Pure Go — no infrastructure imports.
package socketio

import "context"

// statusError is the wire-level status value carried inside every
// SocketErrorEnvelope. Lowercase string per the cross-platform
// contract; clients exact-match this value. Pulled into a package
// constant so the literal lives in exactly one place.
const statusError = "error"

// SocketErrorEnvelope is the ONLY shape used for error responses
// sent over WebSocket. It is intentionally information-poor: data
// is always an empty object, and the event name is the sole
// discriminator the client uses to react.
//
// This shape is a security boundary. No field-level validation
// detail, no internal error message, no stack trace, no debug
// metadata is ever included on the wire. Server-side observability
// (logs, metrics) captures the detail; the client gets only the
// categorical signal.
//
// The Data field is typed map[string]any (not struct{} or
// json.RawMessage) so the zero-marshaling produces a literal `{}`
// across every JSON encoder we might use. A nil map would marshal
// as `null` — which clients would have to special-case. The
// factory below guarantees the map is always non-nil empty.
type SocketErrorEnvelope struct {
	Event  string         `json:"event"`
	Status string         `json:"status"` // always "error"
	Data   map[string]any `json:"data"`   // always non-nil empty; marshals as {}
}

// NewSocketErrorEnvelope produces a minimal error envelope. data is
// always the empty object {} regardless of context — the function
// signature has NO data parameter, making leakage at call sites
// structurally impossible. If a caller ever wants to add detail,
// they have to deliberately bypass the factory, which is reviewable.
//
// The status field is set inside the factory (not configurable by
// the caller) so callers cannot accidentally produce a non-"error"
// envelope from this constructor — the type and status together
// pin the meaning.
func NewSocketErrorEnvelope(eventName string) SocketErrorEnvelope {
	return SocketErrorEnvelope{
		Event:  eventName,
		Status: statusError,
		Data:   map[string]any{},
	}
}

// SocketErrorResponder emits standardized error responses over
// WebSocket. All errors share the SocketErrorEnvelope shape; the
// event name is the only variable. Data is always the empty object
// — see SocketErrorEnvelope's doc comment for the security
// rationale.
//
// Three methods, one per categorical event:
//
//   - EmitBadRequest      — client's fault (decode failure, invalid
//                           input, unsupported value)
//   - EmitInternalError   — server's fault (panic, infra outage,
//                           outbox failure, gRPC failure)
//   - EmitNotFound        — dispatcher could not route the event
//                           (no handler registered for the inbound
//                           event name)
//   - EmitAccessDenied    — authentication check failed (missing /
//                           mismatched / revoked session); the
//                           inner handler did not run
//
// Three explicit methods instead of one generic
// Emit(ctx, sid, eventName) so call sites self-document the
// category and the event name isn't passed as a string parameter
// (the implementation's private emit helper is the only string
// site, and it routes only the three constants above).
//
// Adding a fourth event (RATE_LIMITED, UNAUTHORIZED, …) is a new
// method on this interface — small, safe, additive.
type SocketErrorResponder interface {
	EmitBadRequest(ctx context.Context, socketID string) error
	EmitInternalError(ctx context.Context, socketID string) error
	EmitNotFound(ctx context.Context, socketID string) error
	EmitAccessDenied(ctx context.Context, socketID string) error
}
