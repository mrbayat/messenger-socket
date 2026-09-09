package keys

// Group-info cache keys. The group-service owns the write path
// (cache-aside on the same Redis the public RPCs use). The gateway
// only reads.
//
// Format:
//
//	group:info:{groupID}
const groupInfoPrefix = "group:info:"

// GroupInfo is the cache key for one group's full info record
// (groups + group_settings).
func GroupInfo(groupID string) string {
	return groupInfoPrefix + groupID
}
