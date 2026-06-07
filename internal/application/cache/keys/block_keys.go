package keys

// UserBlockList builds the cache key holding the per-user set of
// blocked users. Format:
//
//	block:user:{userID}
//
// The cache value is a Redis SET whose members are the blocked user
// IDs, written (via SADD) by an upstream service that owns the block
// graph. The gateway only reads it.
func UserBlockList(userID string) string {
	return "block:user:" + userID
}
