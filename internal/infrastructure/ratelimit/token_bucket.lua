-- token_bucket.lua — atomic token-bucket batch lease (skew-free).
--
-- Leases up to ARGV[3] (batch) WHOLE tokens out of the global bucket at
-- KEYS[1], applying continuous refill based on the SERVER's clock
-- (redis.call('TIME')) so the result is immune to clock skew across the
-- N service instances that all lease against this same key.
--
-- Because the read-refill-grant-write happens inside one atomic script,
-- concurrent leases can never over-grant beyond capacity: the sum of all
-- grants handed to all instances is bounded by the global bucket.
--
-- KEYS[1] = bucket key            (e.g. rl:DIRECT_MESSAGE_SEND:u:<userID>)
-- ARGV[1] = capacity              (max tokens / burst ceiling)
-- ARGV[2] = refill_rate           (tokens per second)
-- ARGV[3] = batch                 (max whole tokens to lease this call; 1 = strict per-event)
-- ARGV[4] = ttl_ms                (idle expiry for the key)
--
-- Returns { granted, remaining_floor, retry_after_ms }.

local key      = KEYS[1]
local capacity = tonumber(ARGV[1])
local rate     = tonumber(ARGV[2])
local batch    = tonumber(ARGV[3])
local ttl_ms   = tonumber(ARGV[4])

local t   = redis.call('TIME')                     -- {seconds, microseconds} server clock
local now = t[1] * 1000 + math.floor(t[2] / 1000)  -- current time in ms

local d      = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(d[1])
local last   = tonumber(d[2])
if tokens == nil then
  -- Cold bucket: start full. First lease of a fresh key gets a full burst.
  tokens = capacity
  last   = now
end

-- Continuous refill since the last observation (never negative).
local delta = math.max(0, now - last) / 1000.0
tokens = math.min(capacity, tokens + delta * rate)

-- Lease up to `batch` WHOLE tokens, bounded by availability. Whole tokens
-- only so the local L1 lease is an integer count it can decrement.
local grant = math.floor(math.min(batch, tokens))
tokens = tokens - grant

redis.call('HSET', key, 'tokens', tokens, 'ts', now)
redis.call('PEXPIRE', key, ttl_ms)

-- retry_after only matters when nothing was granted (bucket effectively empty).
local retry_after = 0
if grant == 0 and rate > 0 then
  retry_after = math.ceil((1.0 - tokens) / rate * 1000)  -- ms until >= 1 token
  if retry_after < 0 then
    retry_after = 0
  end
end

return { grant, math.floor(tokens), retry_after }
