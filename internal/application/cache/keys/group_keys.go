package keys

// Group cache keys. The group-messaging-service owns the write path
// (cache-aside on Redis). The gateway only reads.
//
// Formats:
//
//	group:members:summaries:{groupID}  (JSON array of member summaries)
//	user:groups:{userID}               (JSON array of {group_id, created_by, joined_at, is_active})
//	user:groups:version:{userID}       (plain string: TimeUUID or "-")
const (
	groupMembersPrefix      = "group:members:summaries:"
	userGroupsPrefix        = "user:groups:"
	userGroupsVersionPrefix = "user:groups:version:"
)

// GroupMembers is the Redis string key holding a JSON array of member
// summary objects ({user_id, role, status}) for one group.
func GroupMembers(groupID string) string {
	return groupMembersPrefix + groupID
}

// UserGroups is the Redis string key holding a JSON array of
// {group_id, created_by, joined_at, is_active} for one user. An empty
// array "[]" is a valid negative-cache hit.
func UserGroups(userID string) string {
	return userGroupsPrefix + userID
}

// UserGroupsVersion is the Redis string key holding the user's groups
// version (canonical TimeUUID, or "-" when Cassandra has no row).
func UserGroupsVersion(userID string) string {
	return userGroupsVersionPrefix + userID
}
