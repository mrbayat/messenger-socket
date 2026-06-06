package call

import "context"

// StartCallValidator is the structural validator for the CALL_START
// payload. Pure function (no ctx, no I/O): returns nil when the
// payload is structurally valid, or a non-nil error describing the
// violation. The error is for server-side observability ONLY — the
// handler translates a non-nil return into a categorical BAD_REQUEST
// socket event; the error text never reaches the wire.
type StartCallValidator interface {
	Validate(p StartCallPayload) error
}

// RejectCallValidator is the structural validator for the
// CALL_REJECTED inbound payload. Same pure-function + observability-
// only-error contract as StartCallValidator.
type RejectCallValidator interface {
	Validate(p RejectCallPayload) error
}

// AcceptCallValidator is the structural validator for the CALL_ACCEPT
// inbound payload. Same contract as the other call validators.
type AcceptCallValidator interface {
	Validate(p AcceptCallPayload) error
}

// JoinCallValidator is the structural validator for the CALL_JOIN
// inbound payload. Same contract as the other call validators.
type JoinCallValidator interface {
	Validate(p JoinCallPayload) error
}

// CreateWebRtcValidator is the structural validator for the
// CALL_CREATE_WEBRTC inbound payload. Same contract as the other call
// validators.
type CreateWebRtcValidator interface {
	Validate(p CreateWebRtcPayload) error
}

// ConnectWebRtcValidator is the structural validator for the
// CALL_CONNECT_WEBRTC inbound payload. Same contract as the other call
// validators.
type ConnectWebRtcValidator interface {
	Validate(p ConnectWebRtcPayload) error
}

// ProduceValidator is the structural validator for the CALL_PRODUCE
// inbound payload. Same contract as the other call validators.
type ProduceValidator interface {
	Validate(p ProducePayload) error
}

// CallRoomIDGenerator produces the server-side call-room identifier.
// The canonical implementation is UUIDv7 (RFC 9562) — time-ordered
// and k-sortable, useful for log correlation and time-based pruning
// of abandoned rooms. The interface exists so the application layer
// depends on the abstraction, not the infrastructure adapter.
type CallRoomIDGenerator interface {
	NewCallRoomID() string
}

// CallStateStore persists ephemeral call-room state. CreateCall
// writes the room with the store's own TTL policy (the safety net for
// abandoned calls — caller crashed, callee never answered, no
// explicit call:end). GetCall + UpdateCallStatus serve the answer/
// reject/end transitions; Delete lands in a future phase.
type CallStateStore interface {
	CreateCall(ctx context.Context, callRoomID string, data CallSignalingData) error

	// GetCall returns the persisted call state. found is false on a
	// clean miss (never created, expired, or deleted). A corrupt /
	// unparseable entry is treated as a miss (found=false, err=nil) —
	// logged server-side — so callers surface "call not found" rather
	// than an internal error. A non-nil err is reserved for cache
	// transport failures.
	GetCall(ctx context.Context, callRoomID string) (data CallSignalingData, found bool, err error)

	// UpdateCallStatus transitions an existing call's status (e.g.
	// ringing → rejected). No-op if the call expired in the window
	// between read and write. The re-write carries a fresh TTL (the
	// cache port exposes no remaining-TTL read; a terminal record
	// living up to one more TTL window is harmless and the TTL still
	// guarantees eventual cleanup).
	UpdateCallStatus(ctx context.Context, callRoomID string, status CallStatus) error

	// AddCallMember records userID as a participant of the call in the
	// call:members:{callRoomID} SET and (re)applies the members TTL.
	// Idempotent: re-adding the same user is a Redis no-op. Called when
	// a participant joins the media room (CALL_JOIN).
	AddCallMember(ctx context.Context, callRoomID, userID string) error
}
