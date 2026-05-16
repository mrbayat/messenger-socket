package socketsession

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// sessionKeyPrefix is the Redis-key prefix for the auth service's
// session blobs. The full key is sessionKeyPrefix+sessionID. The
// auth service writes these keys with a TTL; this gateway only
// reads. Changing the prefix is a cross-service rollout — do NOT
// "fix" the string without coordinating with the auth service.
const sessionKeyPrefix = "auth:session:"

// SessionReader loads a user session from the auth service's Redis
// store. The three-value return — (data, found, error) — keeps
// "session genuinely doesn't exist" and "infrastructure failure"
// distinct, which matters at the caller: a missing session means
// silent-disconnect (expected outcome on expired sessions); an
// error means INTERNAL_SERVER_ERROR (unexpected infra failure).
//
// Conflating the two would either disconnect users on a transient
// Redis blip (treating error as not-found) or emit
// INTERNAL_SERVER_ERROR for a legitimately-expired session
// (treating not-found as error). Both are user-hostile.
type SessionReader interface {
	// Read fetches the session for sessionID.
	//
	// Returns:
	//   - (data, true,  nil) — session found.
	//   - (zero, false, nil) — session genuinely doesn't exist
	//     (Redis key not present; expected on expired sessions).
	//   - (zero, false, err) — infrastructure failure (Redis down)
	//     OR corrupt session JSON. Callers translate to
	//     INTERNAL_SERVER_ERROR.
	Read(ctx context.Context, sessionID string) (UserSessionData, bool, error)
}

// cacheSessionReader implements SessionReader on top of the
// application Cache port. Composing port.Cache (rather than wrapping
// a raw Redis driver) keeps this package Onion-clean: the package
// has zero infrastructure imports, the existing tested cache adapter
// is reused, and the missing-key semantic (redis.Nil →
// (nil, false, nil)) is already normalised inside the adapter.
type cacheSessionReader struct {
	cache port.Cache
}

// NewSessionReader wires the reader from its single dependency.
func NewSessionReader(cache port.Cache) SessionReader {
	return &cacheSessionReader{cache: cache}
}

// Read fetches and JSON-decodes the session blob.
//
//   - Empty sessionID is defensively a not-found, not an error: the
//     caller should never pass an empty value, but if it does the
//     right outcome is "no such session" rather than a Redis call
//     for an empty key.
//   - cache.Get returns (bytes, found, err) — found=false with err=nil
//     is the "missing key" path; we pass it through verbatim.
//   - JSON unmarshal failure is treated as an error (the data exists
//     but is unusable). Distinct from "not found" so observability
//     can detect cross-service contract drift (auth service writing
//     an incompatible shape).
func (r *cacheSessionReader) Read(ctx context.Context, sessionID string) (UserSessionData, bool, error) {
	if sessionID == "" {
		return UserSessionData{}, false, nil
	}

	key := sessionKeyPrefix + sessionID
	raw, found, err := r.cache.Get(ctx, key)
	if err != nil {
		return UserSessionData{}, false, fmt.Errorf("session read: %w", err)
	}
	if !found {
		return UserSessionData{}, false, nil
	}

	var session UserSessionData
	if err := json.Unmarshal(raw, &session); err != nil {
		// Corrupt session blob — the key exists but the bytes
		// don't decode. Surface as an error (NOT not-found) so
		// the caller emits INTERNAL_SERVER_ERROR and observability
		// catches the contract drift.
		return UserSessionData{}, false, fmt.Errorf("session unmarshal: %w", err)
	}
	return session, true, nil
}
