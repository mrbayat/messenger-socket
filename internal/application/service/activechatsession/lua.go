package activechatsession

// luaDeactivate atomically drops a single device from the per-user
// device set, and, if that was the user's last device in the chat:
//
//   - drops the user from the chat-level set,
//   - drops the chat from the user-chats set (the inverse-lookup
//     SET added in Phase 18b),
//   - deletes the now-empty device key.
//
// Why Lua: the equivalent SREM → SCARD → conditional SREM/SREM/DEL
// sequence in client-side pipeline form is not atomic — two devices
// going offline concurrently could each see SCARD == 0 and both try
// to remove the user, or one device's removal could lose to a
// concurrent Activate of another device. Equally important AFTER
// Phase 18b: the two inverse-lookup SETs (ChatActiveUsers and
// UserActiveChats) MUST stay in lock-step; cleaning one without
// the other (or in two separate round-trips) opens an
// observability window where the two views disagree on "is user X
// active in chat Y?". Running server-side eliminates both races
// and folds five potential round-trips into one.
//
// Script signature:
//
//	KEYS[1] = deviceKey      (use:activate:{userID}:chat:{chatID}:devices)
//	KEYS[2] = chatKey        (chat:activate:{chatID}:users)
//	KEYS[3] = userChatsKey   (user:activate:{userID}:chats)
//	ARGV[1] = deviceID
//	ARGV[2] = userID
//	ARGV[3] = chatID
//
// Return:
//
//	0  if the user has no remaining devices (user fully removed from chat
//	   on BOTH the chat-side and the user-side SETs)
//	N  the number of devices still active for this (userID, chatID)
//	   — both inverse-lookup SETs are LEFT INTACT (user stays
//	   "active in this chat" while at least one device of theirs
//	   is in it).
//
// The user-chats SET is auto-deleted by Redis when its last member
// is SREM'd (standard Redis semantics for empty SETs) — no explicit
// DEL needed there, unlike the device-key DEL above which fires
// while the SET is already empty (post-SREM, pre-deletion-window
// the key still exists with cardinality 0; an explicit DEL is
// belt-and-braces for the timing window).
//
// The active-chat-session service currently discards the return
// value; a future observability phase can surface it.
const luaDeactivate = `redis.call('SREM', KEYS[1], ARGV[1])
local remaining = redis.call('SCARD', KEYS[1])
if remaining == 0 then
    redis.call('SREM', KEYS[2], ARGV[2])
    redis.call('SREM', KEYS[3], ARGV[3])
    redis.call('DEL', KEYS[1])
    return 0
end
return remaining`
