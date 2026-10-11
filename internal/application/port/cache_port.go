package port

import (
	"context"
	"time"
)

// Cache is the application-side abstraction over the key-value cache layer.
//
// The driver type (go-redis) never crosses this boundary; sentinel
// values like redis.Nil are handled inside the adapter and surfaced
// through the typed multi-return shape (e.g. Get's `found` bool).
type Cache interface {
	// HealthCheck pings the cache, honouring ctx for cancellation.
	HealthCheck(ctx context.Context) error

	// Close shuts down the client and releases pooled connections.
	Close() error

	// Get returns the bytes stored at key. found is false on a clean
	// miss with err==nil. A non-nil err indicates a transport-level
	// failure.
	Get(ctx context.Context, key string) (value []byte, found bool, err error)

	// Set writes value under key. ttl > 0 sets a per-key TTL; ttl == 0
	// stores the value without expiry (matches Redis semantics).
	Set(ctx context.Context, key string, value []byte, ttl time.Duration) error

	// Delete removes key. Idempotent: deleting a missing key is not an
	// error.
	Delete(ctx context.Context, key string) error

	// Expire updates the TTL on an existing key. Returns existed=true if
	// the key was present (and the TTL was applied), false otherwise —
	// callers use the bool to distinguish "session refreshed" from
	// "session expired before refresh arrived" without a second
	// round-trip.
	Expire(ctx context.Context, key string, ttl time.Duration) (existed bool, err error)

	// IncrBatch issues an INCR on every key in a single network
	// round-trip via the cache backend's pipeline primitive.
	// Implementations must NOT issue one round-trip per key.
	//
	// Empty keys is a no-op (returns nil without contacting the backend).
	// Per-key INCR results are intentionally discarded — this is the
	// fire-and-forget counter-bump variant; callers that need the new
	// values back use IncrBatchValues.
	//
	// NOTE: no caller today (the former unread-counter consumer was
	// removed). Kept as the values-discarding counterpart to
	// IncrBatchValues; wire it up or drop it if still unused later.
	IncrBatch(ctx context.Context, keys []string) error

	// Incr atomically increments the integer value at key by 1 and
	// returns the new value. Redis INCR semantics: the key is created
	// with initial value 1 if missing. Single round-trip.
	//
	// Used by the device-sequence service to allocate monotonic
	// per-device sequence numbers. The atomicity is the entire
	// correctness guarantee against concurrent callers.
	Incr(ctx context.Context, key string) (int64, error)

	// IncrBatchValues is IncrBatch + return the values. Pipelines
	// every INCR into a single round-trip and returns the new values
	// in the SAME order as keys.
	//
	// Used by the device-sequence service to allocate sequence
	// numbers for a fanout of devices in one round-trip (vs N
	// sequential INCRs). Empty keys returns (nil, nil).
	//
	// Implementations must NOT issue one round-trip per key.
	IncrBatchValues(ctx context.Context, keys []string) ([]int64, error)

	// SetCardinality returns the number of members in the SET stored
	// at key (Redis SCARD). Returns 0 with err==nil for a missing key
	// — that matches Redis semantics and lets callers branch on
	// "online devices" without a separate exists-check round-trip.
	SetCardinality(ctx context.Context, key string) (int64, error)

	// SetCardinalityMany returns the cardinality of multiple SETs in a
	// single pipelined round-trip. The returned map is keyed by the
	// input keys. Missing keys appear with count 0 (Redis SCARD
	// semantics). Empty keys returns an empty non-nil map with no I/O.
	//
	// Implementations must NOT issue one round-trip per key.
	SetCardinalityMany(ctx context.Context, keys []string) (map[string]int64, error)

	// GetMany returns the values for multiple keys in a single
	// pipelined round-trip. The returned map contains only keys that
	// existed and had non-empty values (cache hits). Empty keys
	// returns an empty non-nil map with no I/O.
	//
	// Prefer this over MGet when callers need keyed lookups rather
	// than positional alignment. Implementations must NOT issue one
	// round-trip per key.
	GetMany(ctx context.Context, keys []string) (map[string][]byte, error)

	// SMembers returns every member of the SET stored at key. Missing
	// key returns an empty slice with err==nil. Single round-trip.
	SMembers(ctx context.Context, key string) ([]string, error)

	// SMembersBatch returns the members of every SET in keys via a
	// single network round-trip (pipelined SMEMBERS). The result is
	// positional: out[i] corresponds to keys[i]. Empty keys input
	// returns nil, nil.
	//
	// Implementations must NOT issue one round-trip per key.
	SMembersBatch(ctx context.Context, keys []string) ([][]string, error)

	// MGet reads multiple keys in a single network round-trip
	// (Redis MGET). The result is positional: out[i] is the value at
	// keys[i], or nil for a missing key. Empty keys input returns
	// nil, nil. Large key lists may be split into several MGETs, all
	// sent in that same round-trip.
	//
	// Use this over SMembersBatch when the values are scalar bytes
	// (JSON blobs, counters, etc.) rather than SETs.
	MGet(ctx context.Context, keys []string) ([][]byte, error)

	// HGetAll returns every field/value pair of the Hash at key.
	// Missing key returns (map[string]string{}, nil) — non-nil empty
	// map, no error — matching Redis HGETALL semantics and the
	// project's other read methods. Single round-trip.
	//
	// Use this for membership-style data where the Hash key is the
	// set member and the value optionally carries per-member
	// metadata (role, joined-at, etc.). Callers that only need the
	// keys discard the values cheaply.
	HGetAll(ctx context.Context, key string) (map[string]string, error)

	// HSetWithExpire writes field→value into the Hash at key and
	// (re)applies ttl on that same key, in one pipelined round-trip
	// (HSET + EXPIRE). Idempotent: repeating the same field overwrites
	// the value and refreshes the TTL. Empty field is a caller bug —
	// implementations may still forward it; callers validate first.
	//
	// ttl must be > 0 for the intended presence-subscription use;
	// ttl == 0 means "no expiry" and is allowed for rare callers that
	// manage lifetime separately.
	HSetWithExpire(ctx context.Context, key, field, value string, ttl time.Duration) error

	// HDel removes one or more fields from the Hash at key. Single
	// round-trip. Idempotent: deleting a missing field is a no-op.
	// Redis auto-deletes the Hash key when the last field is removed.
	// Empty fields is a no-op (returns nil without contacting the
	// backend).
	HDel(ctx context.Context, key string, fields ...string) error

	// HExists reports whether field is present in the Hash at key.
	// Missing key returns (false, nil) — same tri-state semantics as
	// SIsMember. Single round-trip (HEXISTS). Use this over HGetAll
	// when only one field's existence matters.
	HExists(ctx context.Context, key, field string) (bool, error)

	// SIsMember reports whether member is in the SET at key. Missing
	// key returns (false, nil) — same tri-state semantics as Get's
	// found bool. Single round-trip (SISMEMBER).
	SIsMember(ctx context.Context, key, member string) (bool, error)

	// SAddWithExpireBatch issues SADD + EXPIRE for every item in items
	// inside a single pipelined round-trip. Every key receives the same
	// ttl. Used by callers that need to atomically (within one
	// round-trip) write to multiple SETs and refresh their TTLs in one
	// shot — the active-chat-session multi-device redesign (Phase 18)
	// is the original consumer. Empty items is a no-op.
	//
	// Implementations must NOT issue one round-trip per item.
	SAddWithExpireBatch(ctx context.Context, items []SAddItem, ttl time.Duration) error

	// SAdd adds one or more members to the SET at key. Single
	// round-trip. NO TTL semantics — distinct from
	// SAddWithExpireBatch (which refreshes a TTL on every call).
	//
	// Use this for SETs whose lifecycle is event-driven rather than
	// time-driven. Adding a TTL there would silently evict members
	// that are still valid; this method lets callers maintain such
	// SETs without TTL plumbing.
	//
	// Empty members is a no-op (returns nil without contacting the
	// backend). SADD on an existing member is a no-op server-side.
	SAdd(ctx context.Context, key string, members ...string) error

	// SRem removes one or more members from the SET at key. Single
	// round-trip. Idempotent: SREM on a non-existent member is a
	// no-op.
	//
	// Auto-deletion: Redis removes the SET key automatically when
	// the last member is removed (standard Redis semantics for
	// empty data-structure keys). Callers do NOT need a follow-up
	// SCARD + DEL — the cleanup happens server-side.
	//
	// Empty members is a no-op (returns nil without contacting the
	// backend).
	SRem(ctx context.Context, key string, members ...string) error

	// ExpireBatch updates the TTL on every key in keys via a single
	// pipelined EXPIRE round-trip. Redis EXPIRE is a no-op on missing
	// keys (returns 0), so this method gives the "refresh only if the
	// key exists" semantics callers want without an additional XX flag
	// — the behaviour is inherent. Empty keys is a no-op.
	ExpireBatch(ctx context.Context, keys []string, ttl time.Duration) error

	// Eval runs a Lua script server-side, atomically. keys are bound to
	// the script's KEYS[] table; args to ARGV[]. The returned int64 is
	// the script's numeric return value (a nil-bulk reply is normalised
	// to 0). Used for atomic compound operations the typed pipeline
	// primitives can't express safely (read-modify-write under
	// concurrent writers).
	Eval(ctx context.Context, script string, keys []string, args []any) (int64, error)

	// EvalInt64s runs a Lua script whose reply is an ARRAY of integers,
	// returning them as []int64 index-aligned with the script's return
	// table. Same server-side atomicity and KEYS[]/ARGV[] binding as
	// Eval — this is the array-returning sibling for batch operations
	// that need a per-element result (e.g. a per-messageId
	// first-claim mask). A nil-bulk reply normalises to (nil, nil).
	// A non-array reply, or a non-integer element, is a typed error.
	EvalInt64s(ctx context.Context, script string, keys []string, args []any) ([]int64, error)

	// EvalBatch runs the same Lua script once per call in a single
	// pipelined round-trip. Each script run is atomic on its own; the
	// batch as a whole is NOT a transaction. The result is positional:
	// out[i] is calls[i]'s reply. A per-call Err means that call's effect
	// is unknown unless the backend guarantees it did not run; callers
	// must not treat it as success. The returned error is non-nil only
	// when nothing could be sent (e.g. closed client). Empty calls
	// returns nil, nil.
	//
	// Implementations must NOT issue one round-trip per call. They may
	// add one extra round-trip to load a script the server does not have.
	EvalBatch(ctx context.Context, script string, calls []EvalCall) ([]EvalResult, error)

	// Exists reports whether key is present in the cache, agnostic to
	// the value's underlying type (STRING, SET, HASH, …). Maps to the
	// Redis EXISTS command. Returns (false, nil) on a clean miss;
	// transport-level failures surface via err.
	//
	// Use this when "is the cache populated?" is the only question —
	// e.g. the IDENTIFY cache-warmup bootstrap checks every warmup
	// cache the same way regardless of how the cache stores its
	// payload. For typed reads (fetch the value, fetch the SET
	// members, fetch the cardinality), prefer the typed methods
	// above so the caller doesn't pay a double round-trip.
	Exists(ctx context.Context, key string) (bool, error)

	// SetNX writes value under key ONLY IF the key does not already
	// exist, applying ttl in the same atomic operation. Returns
	// (true, nil) when the key was created (caller's first-write
	// claim succeeded), (false, nil) when the key already existed
	// (some prior caller already claimed it), or (_, err) on a
	// transport failure.
	//
	// CRITICAL: implementations MUST use the single-call atomic
	// primitive (Redis SET key value NX EX ttl). Splitting into
	// SETNX + EXPIRE is a correctness bug: a crash between the two
	// leaves a key with NO TTL, which permanently blocks every
	// future caller from claiming the same key.
	//
	// ttl == 0 is allowed (no expiry) but the primary intended use
	// is distributed idempotency markers with bounded lifetime —
	// pass a non-zero TTL.
	SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (created bool, err error)
}

// SAddItem describes a single SADD target for SAddWithExpireBatch:
// Members are added to the SET at Key. One item per SET — callers that
// need to write to multiple SETs in a single round-trip supply one
// item per SET.
type SAddItem struct {
	Key     string
	Members []string
}

// EvalCall binds one EvalBatch script run: Keys to KEYS[], Args to ARGV[].
type EvalCall struct {
	Keys []string
	Args []any
}

// EvalResult is one EvalBatch reply: the script's integer result
// (nil-bulk normalised to 0) or that call's error.
type EvalResult struct {
	Value int64
	Err   error
}
