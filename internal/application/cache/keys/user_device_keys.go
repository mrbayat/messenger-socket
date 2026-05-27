package keys

// UserDevices builds the cache key holding the per-user set of
// registered device IDs. Format:
//
//	user:{userID}:devices
//
// The cache value is a Redis SET of device-ID strings, written by
// the signal-keys-service via its UserDeviceCacheService.
// CacheUserDevices RPC. The gateway only READS the key's presence
// (EXISTS) on IDENTIFY; on cache miss it triggers the populate via
// the gRPC client (see userdevicebootstrap).
//
// Matches the format the signal-keys-service owns; do NOT change
// without coordinating with that service.
func UserDevices(userID string) string {
	return "user:" + userID + ":devices"
}
