package keys

// Group cache keys. The group-messaging-service owns the write path
// (cache-aside on Redis). The gateway only reads.
//
// Formats:
//
//	group:members:summaries:{groupID}  (JSON array of member summaries)
//	user:groups:{userID}               (JSON array of group IDs)
const (
	groupMembersPrefix     = "group:members:summaries:"
	userActiveGroupsPrefix = "user:groups:"
)

// GroupMembers is the Redis string key holding a JSON array of member
// summary objects ({user_id, role, status}) for one group.
func GroupMembers(groupID string) string {
	return groupMembersPrefix + groupID
}

// UserActiveGroups is the Redis string key holding a JSON array of
// active, non-deleted group IDs for one user. An empty array "[]" is a
// valid negative-cache hit.
func UserActiveGroups(userID string) string {
	return userActiveGroupsPrefix + userID
}
