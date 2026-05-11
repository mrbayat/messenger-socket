package activechatsession

// luaDeactivate atomically drops a single device from the per-user
// device set, and, if that was the user's last device in the chat,
// drops the user from the chat-level set and deletes the now-empty
// device key.
//
// Why Lua: the equivalent SREM → SCARD → conditional SREM/DEL sequence
// in client-side pipeline form is not atomic — two devices going
// offline concurrently could each see SCARD == 0 and both try to
// remove the user, or one device's removal could lose to a concurrent
// Activate of another device. Running server-side eliminates the race
// window and folds three round-trips into one.
//
// Script signature:
//
//	KEYS[1] = deviceKey  (use:activate:{userID}:chat:{chatID}:devices)
//	KEYS[2] = chatKey    (chat:activate:{chatID}:users)
//	ARGV[1] = deviceID
//	ARGV[2] = userID
//
// Return:
//
//	0  if the user has no remaining devices (user fully removed from chat)
//	N  the number of devices still active for this (userID, chatID)
//
// The active-chat-session service currently discards the return value;
// a future observability phase can surface it.
const luaDeactivate = `redis.call('SREM', KEYS[1], ARGV[1])
local remaining = redis.call('SCARD', KEYS[1])
if remaining == 0 then
    redis.call('SREM', KEYS[2], ARGV[2])
    redis.call('DEL', KEYS[1])
    return 0
end
return remaining`
