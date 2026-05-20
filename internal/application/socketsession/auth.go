package socketsession

import (
	"context"
	"fmt"
)

// AuthValidationResult is the categorical outcome of authenticating
// a socket event. Three values — NOT a bool — because three genuinely
// distinct outcomes exist and conflating any two of them is a
// behaviour bug:
//
//   - AuthValid:      proceed → run the event handler.
//   - AuthDenied:     emit ACCESS_DENIED → handler does NOT run.
//     Session missing, mismatched, or revoked.
//   - AuthInfraError: emit INTERNAL_SERVER_ERROR → handler does NOT run.
//     Redis is down or session JSON is corrupt.
//
// Collapsing AuthDenied and AuthInfraError into a single "failure"
// state would either tell legitimate users "access denied" during a
// Redis outage (self-inflicted lockout) or tell attackers "internal
// error" (weak information leak). Keeping them distinct is the
// correctness requirement; downstream branching is exhaustive.
type AuthValidationResult int

const (
	// AuthValid means the socket's stored session matches the
	// authoritative Redis copy and the event may proceed.
	AuthValid AuthValidationResult = iota

	// AuthDenied means the socket has no stored session, OR the
	// Redis session has been revoked / expired, OR the stored and
	// Redis sessions disagree on userId / deviceId. All three
	// branches collapse to the same wire outcome (ACCESS_DENIED with
	// empty data) — the client never learns which.
	AuthDenied

	// AuthInfraError means the validator could not REACH the
	// authoritative session store (Redis transport failure) OR the
	// stored JSON failed to decode. The socket's identity is
	// unknown — distinct from "definitely revoked" — so the wire
	// outcome is INTERNAL_SERVER_ERROR. The client retries; Redis
	// recovery makes the retry succeed.
	AuthInfraError
)

// SocketAuthValidator is the single decision point for "is this
// socket allowed to run an event right now". The authentication
// middleware orchestrates around it; the validator owns the rules.
//
// The validator is intentionally narrow: it checks session validity
// only. AUTHORIZATION (role / permission gating) is a separate
// concern that would live in a sibling validator and run AFTER this
// one — auth before authz.
//
// Stateless once constructed; safe for concurrent use across every
// connected socket's events.
type SocketAuthValidator interface {
	// Validate checks the socket's stored session against the
	// authoritative Redis copy. Returns the categorical outcome
	// and — on AuthValid — the FRESH session (the Redis copy, which
	// is authoritative for fields like roles or displayName that
	// may have changed since IDENTIFY). On non-valid outcomes the
	// returned UserSessionData is the zero value.
	Validate(ctx context.Context, socketID string) (UserSessionData, AuthValidationResult)
}

// socketAuthValidator implements SocketAuthValidator over the
// permanent SocketSessionStore and SessionReader from the IDENTIFY
// phase. No new Redis-key construction, no new unmarshal — both
// concerns are owned by SessionReader.
//
// NOTE: a future short-TTL local cache (1-5 seconds, per socket)
// would trade a small revocation-latency for a large Redis-load
// reduction if profiling proves per-event Redis reads to be a
// hot-path bottleneck. NOT built today — correctness (instant
// revocation) beats premature optimization, and a Redis GET is
// sub-millisecond.
type socketAuthValidator struct {
	store  SocketSessionStore
	reader SessionReader
}

// NewSocketAuthValidator wires the validator from its two
// permanent dependencies — same components the IDENTIFY handler
// uses; no new infrastructure.
func NewSocketAuthValidator(store SocketSessionStore, reader SessionReader) SocketAuthValidator {
	return &socketAuthValidator{store: store, reader: reader}
}

// Validate runs the four-step gate:
//
//  1. Stored session must exist (socket completed IDENTIFY).
//  2. Fresh Redis read must succeed (transport health).
//  3. Fresh Redis session must exist (not revoked since IDENTIFY).
//  4. UserID AND DeviceID must match across stored and fresh.
//
// Both userID and deviceID are checked — checking only one would
// let a session reassigned to a different device of the SAME user
// pass through wrongly.
//
// On success, the FRESH session is returned — its fields are
// authoritative over the stored copy, which is a snapshot from
// IDENTIFY time.
func (v *socketAuthValidator) Validate(
	ctx context.Context,
	socketID string,
) (UserSessionData, AuthValidationResult) {
	// Step 1 — the socket must have a session stored. Missing
	// entry = socket never completed IDENTIFY, or its session was
	// cleared on disconnect/elsewhere.
	fmt.Println("socketAuthValidator 111", socketID)
	stored, ok := v.store.Get(socketID)
	fmt.Println("socketAuthValidator 222", stored, ok)
	if !ok {
		return UserSessionData{}, AuthDenied
	}

	// Step 2 + 3 — re-read the session from Redis on EVERY event.
	// Catches revocations since IDENTIFY (user logged out on
	// another device, admin forced logout, session TTL elapsed).
	// SessionReader's contract:
	//   (data, true,  nil) — found, healthy.
	//   (zero, false, nil) — not in Redis (revoked / expired).
	//   (zero, false, err) — transport failure or corrupt JSON.
	fresh, found, err := v.reader.Read(ctx, stored.SessionID)
	fmt.Println("socketAuthValidator 333", fresh, found, err)
	if err != nil {
		// Infrastructure failure. NOT an auth denial; the user may
		// be perfectly legitimate. The middleware translates this
		// to INTERNAL_SERVER_ERROR.
		return UserSessionData{}, AuthInfraError
	}
	if !found {
		// Session genuinely gone from Redis — revoked or expired
		// after IDENTIFY. Legitimate denial.
		return UserSessionData{}, AuthDenied
	}

	// Step 4 — the fresh copy must agree with the stored copy on
	// userID AND deviceID. Either field mismatch means the session
	// was reassigned or the socket-stored snapshot diverged from
	// the authoritative state. Both branches deny.
	if fresh.UserID != stored.UserID || fresh.DeviceID != stored.DeviceID {
		return UserSessionData{}, AuthDenied
	}

	// All checks pass. Return the FRESH session — its fields are
	// the authoritative current state.
	return fresh, AuthValid
}
