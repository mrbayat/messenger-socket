package call

import "context"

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
// explicit call:end). GetCall serves follow-up signaling events;
// Delete lands in a future phase.
type CallStateStore interface {
	CreateCall(ctx context.Context, callRoomID string, data CallSignalingData) error

	// GetCall returns the persisted call state. found is false on a
	// clean miss (never created, expired, or deleted). A corrupt /
	// unparseable entry is treated as a miss (found=false, err=nil) —
	// logged server-side — so callers surface "call not found" rather
	// than an internal error. A non-nil err is reserved for cache
	// transport failures.
	GetCall(ctx context.Context, callRoomID string) (data CallSignalingData, found bool, err error)

	// RequireCall returns the persisted call state at
	// call:room:{callRoomID}, asserting the room EXISTS. A clean miss
	// (never created, expired, deleted, or a corrupt entry) returns
	// ErrCallNotFound — callers branch on it with errors.Is. Any other
	// non-nil error is a cache transport failure.
	RequireCall(ctx context.Context, callRoomID string) (CallSignalingData, error)

	// UpdateCallStatus transitions the call at call:room:{callRoomId} to
	// status, leaving every other field of the stored CallSignalingData
	// untouched. Used by the lifecycle events to record WHY a call
	// finished (CALL_LEAVED → ended; CALL_REJECTED → rejected).
	//
	// A missing / expired / corrupt room surfaces ErrCallNotFound, same
	// as RequireCall — callers branch on it with errors.Is. An invalid
	// status value is rejected before any write. Setting the status a
	// call already has is a no-op.
	//
	// NOT atomic: implementations read-modify-write the whole record, so
	// concurrent writers race and the last write wins. Callers that need
	// a genuine compare-and-set must not use this method.
	UpdateCallStatus(ctx context.Context, callRoomID string, status CallStatus) error

	// RequireCallMember is RequireCall PLUS a membership assertion: the
	// call room must exist (ErrCallNotFound otherwise) AND deviceID must
	// be recorded in the call:members:{callRoomID} Hash
	// (ErrNotCallMember otherwise). Same output shape as RequireCall —
	// callers branch on the sentinel errors with errors.Is; any other
	// non-nil error is a cache transport failure.
	RequireCallMember(ctx context.Context, callRoomID, deviceID string) (CallSignalingData, error)

	// AddCallMember records a participant device as a member of the call
	// in the call:members:{callRoomID} Hash (field deviceID → value
	// userID) and (re)applies the members TTL. Idempotent: re-adding the
	// same device overwrites the field. Called when a participant accepts
	// the call (CALL_ACCEPT).
	AddCallMember(ctx context.Context, callRoomID, deviceID, userID string) error

	// ClaimDirectAccept settles the Direct-call "first callee device
	// wins" race in ONE atomic step on call:members:{callRoomID}: unless
	// a receiver device is already recorded, deviceID is recorded (field
	// deviceID → value userID) and the members TTL refreshed. Entries for
	// callerDeviceID, or with an empty field/value, are ignored. A device
	// that is already recorded gets DirectAcceptAlreadyThisDevice even if
	// another receiver is recorded too. Undo a claim with RemoveCallMember.
	ClaimDirectAccept(ctx context.Context, callRoomID, callerDeviceID, deviceID, userID string) (DirectAcceptClaim, error)

	// RemoveCallMember removes the deviceID field from the
	// call:members:{callRoomID} Hash (HDEL). Idempotent: removing an
	// absent field is a no-op. Does NOT touch the key's TTL — the
	// existing expiry is preserved (full cleanup happens via TTL expiry).
	// Called when a participant leaves (CALL_LEAVED).
	RemoveCallMember(ctx context.Context, callRoomID, deviceID string) error

	// ListCallMembers returns every participant device recorded in the
	// call:members:{callRoomID} Hash (HGETALL). A missing/empty Hash
	// yields a non-nil empty slice (no error) — callers branch on len.
	//
	// excludeDeviceID is optional: when non-empty, the member with that
	// device field is dropped from the result (typically the caller's
	// own device so a broadcast does not echo back to the sender).
	ListCallMembers(ctx context.Context, callRoomID, excludeDeviceID string) ([]CallMember, error)
}

// DirectAcceptClaim is the outcome of CallStateStore.ClaimDirectAccept.
type DirectAcceptClaim int

const (
	// DirectAcceptClaimed: no receiver device had accepted; this device
	// is now recorded and owns the accept.
	DirectAcceptClaimed DirectAcceptClaim = iota + 1
	// DirectAcceptAlreadyThisDevice: this device had already accepted.
	DirectAcceptAlreadyThisDevice
	// DirectAcceptAlreadyOtherDevice: a different receiver device won.
	DirectAcceptAlreadyOtherDevice
)

// PeerConnectionQualityFanOut pushes CALL_PEER_CONNECTION_QUALITY
// to every other member of a call when a peer's video uplink
// quality changes. Best-effort and synchronous on the NATS consume
// path (unlike the async push processors): Redis/route failures are
// logged and swallowed. Never panics. Never fails the consumer.
//
// Used by: mediaevent NATS handler for producer.quality.degraded
// and producer.quality.recovered. The handler maps those types onto
// PeerConnectionQuality; this port does not know NATS.
type PeerConnectionQualityFanOut interface {
	FanOut(ctx context.Context, callRoomID, deviceID string, status PeerConnectionQuality)
}
