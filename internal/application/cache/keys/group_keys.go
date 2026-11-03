package keys

// Group cache keys. The group-service owns the write path
// (cache-aside on the same Redis the public RPCs use). The gateway
// only reads.
//
// Formats:
//
//	group:info:{groupID}
//	group:members:{groupID}
//	user:groups:{userID}
const (
	groupInfoPrefix        = "group:info:"
	groupMembersPrefix     = "group:members:"
	userActiveGroupsPrefix = "user:groups:"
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

// UserActiveGroups is the Redis SET of active, non-deleted group ids
// for one user. Written by group-service via SADD; gateway reads via
// EXISTS + SMEMBERS (cache-first ListUserActiveGroups) and SISMEMBER
// (IsUserInGroup — Redis-only membership check).
//
// An empty membership is cached as a SET containing only the sentinel
// member "_" so Redis keeps the key alive (DEL+SADD of zero members
// would drop the key). Readers must filter "_" and treat the key as a
// cached empty list — not a miss.
func UserActiveGroups(userID string) string {
	return userActiveGroupsPrefix + userID
}

// UserActiveGroupsEmptySentinel is the placeholder member written when
// the user has no active groups. Must never be returned to callers.
const UserActiveGroupsEmptySentinel = "_"
