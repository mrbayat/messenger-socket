package keys

// User-device cache keys.
//
//	user:{userID}:devices — HASH of REGISTERED devices +
//	                        metadata (deviceType, platform,
//	                        …). Owned cross-service by the
//	                        signal-keys-service; persists
//	                        across sessions; read by
//	                        GET_MY_DEVICES /
//	                        GET_MY_FULL_DEVICES / IDENTIFY
//	                        pre-warm.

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
//     doc).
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
