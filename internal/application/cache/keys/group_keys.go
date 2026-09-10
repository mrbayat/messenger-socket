package keys

// Group cache keys. The group-service owns the write path
// (cache-aside on the same Redis the public RPCs use). The gateway
// only reads.
//
// Formats:
//
//	group:info:{groupID}
//	group:members:{groupID}
const (
	groupInfoPrefix    = "group:info:"
	groupMembersPrefix = "group:members:"
)

// GroupInfo is the cache key for one group's full info record
// (groups + group_settings).
func GroupInfo(groupID string) string {
	return groupInfoPrefix + groupID
}

// GroupMembers is the Redis HASH of active members for one group.
// Field = userID; value = JSON {role, joinedAt, customTitle}.
func GroupMembers(groupID string) string {
	return groupMembersPrefix + groupID
}
