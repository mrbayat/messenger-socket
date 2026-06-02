package keys

// User-device cache keys.
//
// TWO DISTINCT KEYS, TWO DISTINCT PURPOSES — do not conflate:
//
//	user:{userID}:devices        — HASH of REGISTERED devices +
//	                                metadata (deviceType, platform,
//	                                …). Owned cross-service by the
//	                                signal-keys-service; persists
//	                                across sessions; read by
//	                                GET_MY_DEVICES /
//	                                GET_MY_FULL_DEVICES / IDENTIFY
//	                                pre-warm.
//
//	user:{userID}:online-devices — SET of currently-CONNECTED device
//	                                IDs. Gateway-owned, ephemeral;
//	                                populated on IDENTIFY (SADD) and
//	                                pruned on disconnect (SREM).
//	                                Subset of the registered HASH at
//	                                any moment. Read by future
//	                                routing decisions ("which
//	                                devices of this user are online
//	                                right now?").
//
// They never overlap in lifecycle: the HASH is the registration
// truth; the SET is the connection truth. A consumer that needs
// "currently-online registered devices" intersects the two.

// UserDevices builds the cache key holding the per-user registered
// devices. Format:
//
//	user:{userID}:devices
//
// The cache value is a Redis HASH written by the signal-keys-service
// via its UserDeviceCacheService.CacheUserDevices RPC:
//
//	field = deviceID (opaque string)
//	value = device-metadata JSON (deviceType, platform, …)
//
// READERS today:
//   - userdevicequery.Service — EXISTS / HGETALL (field names only;
//     values intentionally discarded — the project's standard idiom
//     for membership-style HASH reads, see cache_port.go HGetAll
//     doc + usergroups.hashKeysToSet).
//
// HASH-vs-SET COORDINATION (cross-service):
//
//	The signal-keys-service has historically populated this key as
//	a Redis SET (SADD key id1 id2 ...). The current spec calls for
//	a HASH (HSET key id1 metadataJSON ...). Until the server side
//	migrates from SADD → HSET, HGETALL against the legacy SET
//	returns WRONGTYPE; the userdevicequery service catches that
//	and degrades to an empty device list (logged WARN) to keep
//	cache-miss-style events best-effort during the rollout. The
//	gateway codes against the HASH shape; the server-side switch
//	is the coordinated change that activates real reads.
//
// Matches the format the signal-keys-service owns; do NOT change
// without coordinating with that service.
func UserDevices(userID string) string {
	return "user:" + userID + ":devices"
}

// UserOnlineDevices builds the cache key holding the SET of
// currently-CONNECTED device IDs for the given user. Format:
//
//	user:{userID}:online-devices
//
// DISTINCT from UserDevices — see the package-overview comment
// above for the full contrast. The HASH is registration truth
// (cross-service contract); this SET is connection truth (gateway
// ephemeral). Do NOT merge the two keys or read one when meaning
// the other.
//
// LIFECYCLE (owned by useronlinedevices.Service):
//   - SADD + EXPIRE on successful IDENTIFY — fire-and-forget via
//     AsyncRunner (after rooms join; not blocking IDENTIFY_ACK).
//     The EXPIRE refreshes the key's TTL to the
//     userOnlineDevicesTTL constant (1 day today) on EVERY
//     IDENTIFY, so the entry persists as long as the user keeps
//     reconnecting within the window.
//   - SREM on socket disconnect (after the authenticated-session
//     gate; before the rest of disconnect cleanup). Does NOT
//     refresh the TTL — pure subtraction.
//   - Redis auto-deletes the SET key server-side when the last
//     member is SREM'd (standard empty-data-structure cleanup)
//     OR when the TTL expires (whichever comes first).
//
// TTL SAFETY NET: the TTL is the cleanup fallback for ungraceful
// disconnects (process crash, force-kill, network partition) where
// the disconnect handler never ran and the entry would otherwise
// linger forever. Worst-case staleness is bounded to one TTL
// window.
//
// Gateway-internal: this format is NOT a cross-service contract;
// it can evolve without coordinating with other services. If a
// downstream service ever wants to read it, freeze the format at
// that point.
func UserOnlineDevices(userID string) string {
	return "user:" + userID + ":online-devices"
}
