package dragonfly

// The atomic fencing scripts. These are the AUTHORITATIVE enforcement of the
// register/deregister/reap invariants (the domain routing.Should* functions
// are the matching specification). Every epoch comparison is numeric on both
// sides (tonumber == tonumber); ids compare as strings.
//
// Schema:
//   reg:sess:{socketId}  STRING  JSON session record (whole-key TTL backstop)
//   reg:user:{userId}    SET     members = socketId
//   reg:node:{nodeId}    HASH    field = socketId, value = "userId|deviceId|epoch"

// registerScript — compare-before-write. Wins iff newEpoch >= stored epoch.
// KEYS: reg:sess, reg:user, reg:node
// ARGV: recordJSON, newEpoch, connTTLseconds, socketId, nodeMember("userId|deviceId|epoch")
const registerScript = `
local newEpoch = tonumber(ARGV[2])
local existing = redis.call('GET', KEYS[1])
if existing then
  local ok, stored = pcall(cjson.decode, existing)
  if ok and tonumber(stored.epoch) > newEpoch then
    return 0
  end
end
redis.call('SET', KEYS[1], ARGV[1], 'EX', tonumber(ARGV[3]))
redis.call('SADD', KEYS[2], ARGV[4])
redis.call('HSET', KEYS[3], ARGV[4], ARGV[5])
return 1
`

// deregisterScript — compare-and-delete. Removes only if stored epoch equals
// mine (numeric). A newer epoch owns the socket => touch nothing.
// KEYS: reg:sess, reg:user, reg:node
// ARGV: socketId, myEpoch
const deregisterScript = `
local existing = redis.call('GET', KEYS[1])
if not existing then
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 0
end
local ok, stored = pcall(cjson.decode, existing)
if ok and tonumber(stored.epoch) == tonumber(ARGV[2]) then
  redis.call('DEL', KEYS[1])
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 1
end
return 0
`

// reapScript — fenced by the dead node's lease (must be absent), node
// (string equality) AND epoch (numeric <=). Every outcome has its own code:
//
//	1 removed: record, user member and node field deleted
//	0 already gone: no record; stale user member + node field removed
//	2 moved: record owned by another node; only the dead node's field removed
//	3 newer epoch on the dead node: nothing touched
//	4 lease alive: nothing touched
//	5 unreadable record: nothing touched
//
// KEYS: reg:sess, reg:user, reg:node(dead), node:lease(dead)
// ARGV: socketId, deadNodeId, memberEpoch
const reapScript = `
if redis.call('EXISTS', KEYS[4]) == 1 then
  return 4
end
local existing = redis.call('GET', KEYS[1])
if not existing then
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 0
end
local ok, stored = pcall(cjson.decode, existing)
if not ok or type(stored) ~= 'table' or not tonumber(stored.epoch) then
  return 5
end
if stored.nodeId ~= ARGV[2] then
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 2
end
if tonumber(stored.epoch) <= tonumber(ARGV[3]) then
  redis.call('DEL', KEYS[1])
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 1
end
return 3
`

// renewLeaseScript — sets the lease, records membership and clears this
// node's candidacy in one step, and reports continuity: 1 only if the lease
// existed and held this process's token, else 0 (lapsed, or written by
// another incarnation using the same node id).
// KEYS: node:lease, node:registry, reap:candidate
// ARGV: token, ttlMillis, nodeId
const renewLeaseScript = `
local prev = redis.call('GET', KEYS[1])
redis.call('SET', KEYS[1], ARGV[1], 'PX', tonumber(ARGV[2]))
redis.call('SADD', KEYS[2], ARGV[3])
redis.call('DEL', KEYS[3])
if prev == ARGV[1] then
  return 1
end
return 0
`

// deregisterNodeScript — graceful shutdown of one incarnation.
//
//	2 lease held by another incarnation: nothing touched
//	1 own lease (if any) deleted; node had no sessions, membership removed
//	0 own lease (if any) deleted; sessions remain, membership kept for the reaper
//
// KEYS: node:lease, reap:candidate, node:registry, reg:node
// ARGV: token, nodeId
const deregisterNodeScript = `
local cur = redis.call('GET', KEYS[1])
if cur and cur ~= ARGV[1] then
  return 2
end
if cur then
  redis.call('DEL', KEYS[1])
end
if redis.call('HLEN', KEYS[4]) > 0 then
  return 0
end
redis.call('DEL', KEYS[2])
redis.call('SREM', KEYS[3], ARGV[2])
return 1
`

// renewLockScript — compare-and-expire. KEYS: reap:lock. ARGV: token, ttlMillis.
const renewLockScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('PEXPIRE', KEYS[1], tonumber(ARGV[2]))
end
return 0
`

// releaseLockScript — compare-and-delete. KEYS: reap:lock. ARGV: token.
const releaseLockScript = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
`

// finalizeReapScript — removes a reaped node only when its session hash is
// empty, its lease is absent and the caller still owns the lock.
//
//	1 finalized, 2 node hash not empty, 3 lease alive, 4 lock lost
//
// KEYS: reg:node, node:lease, reap:lock, reap:candidate, node:registry
// ARGV: token, nodeId
const finalizeReapScript = `
if redis.call('GET', KEYS[3]) ~= ARGV[1] then
  return 4
end
if redis.call('EXISTS', KEYS[2]) == 1 then
  return 3
end
if redis.call('HLEN', KEYS[1]) > 0 then
  return 2
end
redis.call('DEL', KEYS[4])
redis.call('SREM', KEYS[5], ARGV[2])
redis.call('DEL', KEYS[3])
return 1
`

// pruneMemberScript — atomic self-fencing lazy prune. SREM the member ONLY if
// its session record is still absent (not concurrently re-registered). Does
// not rely on socketId uniqueness.
// KEYS: reg:sess, reg:user
// ARGV: socketId
const pruneMemberScript = `
if redis.call('GET', KEYS[1]) then return 0 end
return redis.call('SREM', KEYS[2], ARGV[1])
`
