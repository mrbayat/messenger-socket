package redis

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/matfagroup/otelkit/rediskit"
	"github.com/redis/go-redis/v9"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/infrastructure/config"
)

// Client is a thin wrapper around *redis.Client that satisfies the
// application's Cache port. Use Inner to access the raw client from
// adapters that need it.
type Client struct {
	inner  *redis.Client // never reassigned; safe to read without locking
	closed atomic.Bool
}

// Options maps cfg onto go-redis options. ContextTimeoutEnabled makes a
// caller's ctx deadline bound the socket read/write too; without it
// go-redis ignores ctx deadlines and only the client timeouts apply.
// A command that times out closes its connection, so a deadline far
// below normal Redis latency causes reconnect churn.
func Options(cfg config.RedisConfig) *redis.Options {
	return &redis.Options{
		Addr:                  cfg.Addr,
		Password:              cfg.Password,
		DB:                    cfg.DB,
		PoolSize:              cfg.PoolSize,
		MinIdleConns:          cfg.MinIdleConns,
		DialTimeout:           cfg.DialTimeout,
		ReadTimeout:           cfg.ReadTimeout,
		WriteTimeout:          cfg.WriteTimeout,
		PoolTimeout:           cfg.PoolTimeout,
		ContextTimeoutEnabled: true,
	}
}

// New constructs a pool-tuned redis client and pings the server so callers
// fail fast on misconfiguration or unreachable hosts. The returned cleanup
// closes the client and is chained by Wire on partial-init failure.
func New(ctx context.Context, cfg config.RedisConfig) (*Client, func(), error) {
	inner := redis.NewClient(Options(cfg))

	if err := rediskit.Instrument(inner); err != nil {
		_ = inner.Close()
		return nil, nil, fmt.Errorf("redis: instrument: %w", err)
	}

	if err := inner.Ping(ctx).Err(); err != nil {
		_ = inner.Close()
		return nil, nil, fmt.Errorf("redis: ping: %w", err)
	}

	c := &Client{inner: inner}
	return c, func() { _ = c.Close() }, nil
}

// Wrap adapts an already-configured go-redis client (for example one
// carrying test hooks). The caller owns its options and instrumentation.
func Wrap(inner *redis.Client) *Client { return &Client{inner: inner} }

// HealthCheck pings the server, honouring ctx for cancellation.
func (c *Client) HealthCheck(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	return c.inner.Ping(ctx).Err()
}

// Get fetches the bytes stored at key. found is false on a clean miss
// (Redis nil reply) with err==nil so callers can branch on hit/miss
// without importing the go-redis sentinel. Network/protocol errors
// surface via err.
func (c *Client) Get(ctx context.Context, key string) ([]byte, bool, error) {
	if c.closed.Load() {
		return nil, false, ErrClientClosed
	}
	b, err := c.inner.Get(ctx, key).Bytes()
	if err != nil {
		if err == redis.Nil {
			return nil, false, nil
		}
		return nil, false, err
	}
	return b, true, nil
}

// Set writes value under key. ttl > 0 sets the per-key TTL; ttl == 0
// stores without expiry. Single round-trip (SET key value EX ttl).
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	return c.inner.Set(ctx, key, value, ttl).Err()
}

// Exists reports whether key is present, agnostic to the value type
// (STRING, SET, HASH, …). Maps to Redis EXISTS. Returns (false, nil)
// on a clean miss; network/protocol errors surface via err.
//
// EXISTS in Redis returns the count of keys that exist among its
// arguments — for a single key, 0 (missing) or 1 (present). The bool
// conversion below normalises that to a yes/no without leaking the
// count to the caller (the port contract has no need for it).
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	if c.closed.Load() {
		return false, ErrClientClosed
	}
	n, err := c.inner.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// SetNX writes value under key ONLY IF the key does not already
// exist, with ttl applied in the SAME atomic operation. Returns
// (true, nil) when the key was newly created (NX guard fired);
// (false, nil) when the key already existed (NX guard blocked);
// (_, err) on transport failure.
//
// Single Redis round-trip: SET key value NX EX ttl. The atomicity
// is the entire point — splitting into SETNX followed by EXPIRE is
// two round trips, and a process crash between them leaves a key
// without TTL that PERMANENTLY blocks every future caller. The
// project's distributed-idempotency users (MessageAckTracker,
// future similar features) depend on this single-call shape.
//
// go-redis/v9 exposes the primitive as Cmdable.SetNX, which issues
// SET key value NX EX ttl on the wire; the *BoolCmd return
// distinguishes "we created it" from "it already existed."
func (c *Client) SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	if c.closed.Load() {
		return false, ErrClientClosed
	}
	created, err := c.inner.SetNX(ctx, key, value, ttl).Result()
	if err != nil {
		return false, err
	}
	return created, nil
}

// Delete removes key. Returns nil if the key did not exist (Redis
// returns a count, not an error, on missing keys).
func (c *Client) Delete(ctx context.Context, key string) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	return c.inner.Del(ctx, key).Err()
}

// Expire updates the TTL on an existing key. The bool reports whether
// the key existed (and therefore whether the TTL was applied) so
// callers can distinguish refresh-success from refresh-after-expiry
// without a second round-trip.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	if c.closed.Load() {
		return false, ErrClientClosed
	}
	return c.inner.Expire(ctx, key, ttl).Result()
}

// SetCardinality returns the SCARD of the set at key. Missing key
// returns 0 with err==nil — Redis SCARD semantics; callers can branch
// on "any online devices?" without a separate EXISTS round-trip.
func (c *Client) SetCardinality(ctx context.Context, key string) (int64, error) {
	if c.closed.Load() {
		return 0, ErrClientClosed
	}
	return c.inner.SCard(ctx, key).Result()
}

// SetCardinalityMany returns SCARD for every key via a single
// pipelined round-trip. Missing keys appear as 0. Empty keys returns
// an empty non-nil map with no I/O.
func (c *Client) SetCardinalityMany(ctx context.Context, keys []string) (map[string]int64, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(keys) == 0 {
		return make(map[string]int64), nil
	}
	pipe := c.inner.Pipeline()
	cmds := make(map[string]*redis.IntCmd, len(keys))
	for _, key := range keys {
		cmds[key] = pipe.SCard(ctx, key)
	}
	// SCARD on a missing key returns 0 (not redis.Nil); still guard
	// Nil in case a mixed pipeline ever surfaces it.
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	result := make(map[string]int64, len(keys))
	for key, cmd := range cmds {
		val, _ := cmd.Result()
		result[key] = val
	}
	return result, nil
}

// GetMany returns values for every key via a single pipelined
// round-trip. Only hits with non-empty values appear in the map.
// Empty keys returns an empty non-nil map with no I/O.
func (c *Client) GetMany(ctx context.Context, keys []string) (map[string][]byte, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(keys) == 0 {
		return make(map[string][]byte), nil
	}
	pipe := c.inner.Pipeline()
	cmds := make(map[string]*redis.StringCmd, len(keys))
	for _, key := range keys {
		cmds[key] = pipe.Get(ctx, key)
	}
	// GET on a missing key yields redis.Nil; pipe.Exec aggregates that
	// as its return value when every miss is Nil — treat it as success.
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	result := make(map[string][]byte)
	for key, cmd := range cmds {
		val, err := cmd.Bytes()
		if err == nil && len(val) > 0 {
			result[key] = val
		}
	}
	return result, nil
}

// SMembers returns every member of the set at key in a single
// SMEMBERS round-trip. Missing key returns an empty slice and nil
// error.
func (c *Client) SMembers(ctx context.Context, key string) ([]string, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	return c.inner.SMembers(ctx, key).Result()
}

// MGet reads every key in a single Redis MGET round-trip. Missing
// keys are returned as nil byte slices at their positions; the result
// length matches len(keys). go-redis returns each value as a string
// or nil — both shapes are normalised here so callers receive a
// uniform [][]byte.
func (c *Client) MGet(ctx context.Context, keys []string) ([][]byte, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) <= mgetChunk {
		vals, err := c.inner.MGet(ctx, keys...).Result()
		if err != nil {
			return nil, err
		}
		out := make([][]byte, len(keys))
		fillMGet(out, vals)
		return out, nil
	}
	pipe := c.inner.Pipeline()
	cmds := make([]*redis.SliceCmd, 0, (len(keys)+mgetChunk-1)/mgetChunk)
	for lo := 0; lo < len(keys); lo += mgetChunk {
		cmds = append(cmds, pipe.MGet(ctx, keys[lo:min(lo+mgetChunk, len(keys))]...))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make([][]byte, len(keys))
	for i, cmd := range cmds {
		fillMGet(out[i*mgetChunk:], cmd.Val())
	}
	return out, nil
}

// mgetChunk caps the keys per MGET command so one huge reply cannot
// monopolise the server; larger lookups pipeline several MGETs.
const mgetChunk = 512

func fillMGet(out [][]byte, vals []any) {
	for i, v := range vals {
		switch typed := v.(type) {
		case nil:
			// missing key — leave out[i] as nil
		case string:
			out[i] = []byte(typed)
		case []byte:
			out[i] = typed
		}
	}
}

// SMembersBatch reads every set in keys via a single pipelined
// round-trip and returns each set's members positionally:
// out[i] == members of keys[i]. A fresh pipeline is opened per call
// (pipelines are not concurrency-safe; the underlying *redis.Client
// is). Per-key errors surface aggregated through pipe.Exec(ctx).
func (c *Client) SMembersBatch(ctx context.Context, keys []string) ([][]string, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}
	pipe := c.inner.Pipeline()
	cmds := make([]*redis.StringSliceCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.SMembers(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make([][]string, len(keys))
	for i, cmd := range cmds {
		out[i] = cmd.Val()
	}
	return out, nil
}

// HGetAll returns every field/value pair of the Hash at key in a
// single HGETALL round-trip. Missing key returns an empty (non-nil)
// map with err==nil — Redis HGETALL semantics. Callers using the
// result as a set membership lookup can iterate keys cheaply; the
// values carry optional per-member metadata.
func (c *Client) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	res, err := c.inner.HGetAll(ctx, key).Result()
	if err != nil {
		return nil, err
	}
	if res == nil {
		return map[string]string{}, nil
	}
	return res, nil
}

// HSetWithExpire pipelines HSET + EXPIRE for one Hash field in a
// single round-trip. Refreshes key TTL on every write (same shape as
// SAddWithExpireBatch, but Hash-field scoped).
func (c *Client) HSetWithExpire(ctx context.Context, key, field, value string, ttl time.Duration) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	pipe := c.inner.Pipeline()
	pipe.HSet(ctx, key, field, value)
	if ttl > 0 {
		pipe.Expire(ctx, key, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// HDel removes fields from the Hash at key. Empty fields is a no-op.
func (c *Client) HDel(ctx context.Context, key string, fields ...string) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(fields) == 0 {
		return nil
	}
	return c.inner.HDel(ctx, key, fields...).Err()
}

// HExists reports whether field is present in the Hash at key in a
// single HEXISTS round-trip. A missing key returns (false, nil) —
// Redis HEXISTS semantics.
func (c *Client) HExists(ctx context.Context, key, field string) (bool, error) {
	if c.closed.Load() {
		return false, ErrClientClosed
	}
	return c.inner.HExists(ctx, key, field).Result()
}

// IncrBatch increments every key in a single Redis pipeline — one
// network round-trip regardless of len(keys). The per-key INCR results
// are discarded; callers that need values back use IncrBatchValues
// instead.
//
// A fresh pipeline is opened per call (pipelines are not safe to share
// across goroutines, but the underlying *redis.Client is). Per-key
// errors surface aggregated through pipe.Exec(ctx)'s error return.
func (c *Client) IncrBatch(ctx context.Context, keys []string) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(keys) == 0 {
		return nil
	}
	pipe := c.inner.Pipeline()
	for _, k := range keys {
		pipe.Incr(ctx, k)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Incr atomically increments the integer value at key by 1 and
// returns the new value. Redis INCR — single round-trip; key is
// created with initial value 1 if missing.
//
// Used by the device-sequence service to allocate monotonic
// per-device sequence numbers. The atomicity is the entire
// correctness guarantee against concurrent callers.
func (c *Client) Incr(ctx context.Context, key string) (int64, error) {
	if c.closed.Load() {
		return 0, ErrClientClosed
	}
	return c.inner.Incr(ctx, key).Result()
}

// IncrBatchValues pipelines INCR for every key in one round-trip and
// returns the new values in the SAME order as keys. Used by the
// device-sequence service's fanout-allocation path so a message to
// N devices allocates N sequence numbers in ONE Redis round-trip,
// not N.
//
// Empty keys returns (nil, nil). A fresh pipeline is opened per call
// (pipelines are not concurrency-safe; the underlying *redis.Client
// is). The first per-key error aborts the batch via pipe.Exec(ctx)'s
// error return.
func (c *Client) IncrBatchValues(ctx context.Context, keys []string) ([]int64, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(keys) == 0 {
		return nil, nil
	}
	pipe := c.inner.Pipeline()
	cmds := make([]*redis.IntCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.Incr(ctx, k)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	out := make([]int64, len(keys))
	for i, cmd := range cmds {
		v, err := cmd.Result()
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

// SIsMember reports whether member is in the SET at key. A missing key
// returns (false, nil) — Redis SISMEMBER semantics; callers branch on
// the bool without an extra EXISTS round-trip.
func (c *Client) SIsMember(ctx context.Context, key, member string) (bool, error) {
	if c.closed.Load() {
		return false, ErrClientClosed
	}
	return c.inner.SIsMember(ctx, key, member).Result()
}

// SAddWithExpireBatch pipelines SADD + EXPIRE for every item in one
// round-trip. All keys receive the same ttl. Per-item results are
// discarded — callers that needed pre-existing membership counts would
// be using a Lua script instead.
//
// A fresh pipeline is opened per call (pipelines are not concurrency
// safe; *redis.Client is). Per-op errors surface aggregated through
// pipe.Exec(ctx).
func (c *Client) SAddWithExpireBatch(ctx context.Context, items []port.SAddItem, ttl time.Duration) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(items) == 0 {
		return nil
	}
	pipe := c.inner.Pipeline()
	for _, item := range items {
		members := make([]any, len(item.Members))
		for i, m := range item.Members {
			members[i] = m
		}
		pipe.SAdd(ctx, item.Key, members...)
		pipe.Expire(ctx, item.Key, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// SAdd implements port.Cache.SAdd — single-key SADD with NO TTL.
// Distinct from SAddWithExpireBatch (which always refreshes a TTL);
// this method exists for SETs whose lifecycle is event-driven
// (lifecycle-managed by the caller via SAdd/SRem) rather than
// time-driven.
//
// Empty members short-circuits — no network call.
func (c *Client) SAdd(ctx context.Context, key string, members ...string) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(members) == 0 {
		return nil
	}
	args := make([]any, len(members))
	for i, m := range members {
		args[i] = m
	}
	return c.inner.SAdd(ctx, key, args...).Err()
}

// SRem implements port.Cache.SRem — single-key SREM. Idempotent at
// the Redis level (removing a non-existent member is a no-op).
//
// Redis auto-deletes the SET key when the last member is removed —
// callers do NOT need a follow-up SCARD + DEL for cleanup.
//
// Empty members short-circuits — no network call.
func (c *Client) SRem(ctx context.Context, key string, members ...string) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(members) == 0 {
		return nil
	}
	args := make([]any, len(members))
	for i, m := range members {
		args[i] = m
	}
	return c.inner.SRem(ctx, key, args...).Err()
}

// ExpireBatch pipelines EXPIRE for every key in keys in a single
// round-trip. Redis EXPIRE returns 0 (and applies no TTL) when the key
// does not exist, so this method inherently behaves as "refresh only
// if the key exists" — no XX flag plumbing required.
func (c *Client) ExpireBatch(ctx context.Context, keys []string, ttl time.Duration) error {
	if c.closed.Load() {
		return ErrClientClosed
	}
	if len(keys) == 0 {
		return nil
	}
	pipe := c.inner.Pipeline()
	for _, k := range keys {
		pipe.Expire(ctx, k, ttl)
	}
	_, err := pipe.Exec(ctx)
	return err
}

// Eval runs a Lua script atomically on the Redis server. keys are
// bound to KEYS[]; args to ARGV[]. The script's numeric return value
// is surfaced as int64; a nil-bulk reply (script returns no value) is
// normalised to (0, nil) so callers don't have to import the redis
// sentinel. Non-numeric Lua returns are coerced where possible by the
// driver, or surface as an error.
func (c *Client) Eval(ctx context.Context, script string, keys []string, args []any) (int64, error) {
	if c.closed.Load() {
		return 0, ErrClientClosed
	}
	res, err := c.inner.Eval(ctx, script, keys, args...).Int64()
	if err != nil {
		if err == redis.Nil {
			return 0, nil
		}
		return 0, err
	}
	return res, nil
}

// EvalInt64s runs a Lua script whose reply is an ARRAY, returning the
// elements as []int64. keys bind to KEYS[]; args to ARGV[]. A nil-bulk
// reply (redis.Nil) normalises to (nil, nil). go-redis decodes RESP
// integers as int64, so a well-formed integer array maps cleanly; a
// non-array reply or a non-integer element surfaces as a typed error
// so a caller never silently misreads a mask.
//
// Array-returning sibling of Eval. Used by the batch first-ack claim
// (one HSETNX per field, returning a per-field 1/0 mask).
func (c *Client) EvalInt64s(ctx context.Context, script string, keys []string, args []any) ([]int64, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	raw, err := c.inner.Eval(ctx, script, keys, args...).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}
	arr, ok := raw.([]any)
	if !ok {
		return nil, fmt.Errorf("redis: eval-int64s: unexpected reply type %T", raw)
	}
	out := make([]int64, len(arr))
	for i, v := range arr {
		n, ok := v.(int64)
		if !ok {
			return nil, fmt.Errorf("redis: eval-int64s: element %d not int64 (%T)", i, v)
		}
		out[i] = n
	}
	return out, nil
}

// EvalBatch pipelines one EVALSHA per call into a single round-trip. Calls
// rejected with NOSCRIPT never ran, so only those are re-sent as EVAL (which
// also loads the script) in one more round-trip. Any other per-call error
// is reported as is: after a transport failure it is unknown whether the
// script ran, so it is never retried here. Nil-bulk replies normalise to 0.
func (c *Client) EvalBatch(ctx context.Context, script string, calls []port.EvalCall) ([]port.EvalResult, error) {
	if c.closed.Load() {
		return nil, ErrClientClosed
	}
	if len(calls) == 0 {
		return nil, nil
	}
	sha := redis.NewScript(script).Hash()
	out := make([]port.EvalResult, len(calls))
	all := make([]int, len(calls))
	for i := range all {
		all[i] = i
	}
	missing := c.evalPipeline(ctx, calls, all, out, func(p redis.Pipeliner, call port.EvalCall) *redis.Cmd {
		return p.EvalSha(ctx, sha, call.Keys, call.Args...)
	})
	if len(missing) > 0 {
		c.evalPipeline(ctx, calls, missing, out, func(p redis.Pipeliner, call port.EvalCall) *redis.Cmd {
			return p.Eval(ctx, script, call.Keys, call.Args...)
		})
	}
	return out, nil
}

// evalPipeline runs calls[idx] in one pipeline, fills out, and returns the
// indexes that failed with NOSCRIPT.
func (c *Client) evalPipeline(
	ctx context.Context, calls []port.EvalCall, idx []int, out []port.EvalResult,
	send func(redis.Pipeliner, port.EvalCall) *redis.Cmd,
) []int {
	pipe := c.inner.Pipeline()
	cmds := make([]*redis.Cmd, len(idx))
	for j, i := range idx {
		cmds[j] = send(pipe, calls[i])
	}
	_, _ = pipe.Exec(ctx) // per-command errors are inspected below
	var noScript []int
	for j, cmd := range cmds {
		i := idx[j]
		n, err := cmd.Int64()
		switch {
		case err == nil:
			out[i] = port.EvalResult{Value: n}
		case errors.Is(err, redis.Nil):
			out[i] = port.EvalResult{}
		case redis.HasErrorPrefix(err, "NOSCRIPT"):
			noScript = append(noScript, i)
			out[i] = port.EvalResult{Err: err}
		default:
			out[i] = port.EvalResult{Err: err}
		}
	}
	return noScript
}

// Close releases pooled connections. Safe to call multiple times and
// concurrently with other methods: a command already past its closed
// check fails inside go-redis with the same ErrClientClosed.
func (c *Client) Close() error {
	if !c.closed.CompareAndSwap(false, true) {
		return nil
	}
	return c.inner.Close()
}
