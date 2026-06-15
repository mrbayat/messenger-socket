package keys

// Admin-session cache keys.

// AdminOnlineDevice builds the cache key holding the device id an
// admin user is currently connected on. Format:
//
//	admin:online-device:{userID}
//
// The cache value is the opaque deviceID string (NOT JSON). Written
// on IDENTIFY when the authenticated session carries the admin role
// (with a 30-minute TTL as a safety net for ungraceful disconnects),
// and deleted on disconnect of an admin session.
//
// One key per admin user: a later IDENTIFY overwrites the value with
// the most-recent admin device, and a disconnect removes the key.
// Gateway-internal and ephemeral — this format is NOT a cross-service
// contract and can evolve without coordination. Lifecycle is owned by
// adminonlinedevice.Service.
func AdminOnlineDevice(userID string) string {
	return "admin:online-device:" + userID
}
