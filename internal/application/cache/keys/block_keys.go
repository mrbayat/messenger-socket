package keys

// UserBlockList builds the cache key holding the per-user list of
// block records. Format:
//
//	blocked:list:{userID}:user
//
// The cache value is a JSON-encoded []block.UserBlockRecord, written
// by an upstream service that owns the block graph. The gateway only
// reads it.
func UserBlockList(userID string) string {
	return "blocked:list:" + userID + ":user"
}
