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

// reapScript — fenced by node (string equality) AND epoch (numeric <=).
// KEYS: reg:sess, reg:user, reg:node(dead)
// ARGV: socketId, deadNodeId, memberEpoch
const reapScript = `
local existing = redis.call('GET', KEYS[1])
if not existing then
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 0
end
local ok, stored = pcall(cjson.decode, existing)
if ok and stored.nodeId == ARGV[2] and tonumber(stored.epoch) <= tonumber(ARGV[3]) then
  redis.call('DEL', KEYS[1])
  redis.call('SREM', KEYS[2], ARGV[1])
  redis.call('HDEL', KEYS[3], ARGV[1])
  return 1
end
return 0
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
