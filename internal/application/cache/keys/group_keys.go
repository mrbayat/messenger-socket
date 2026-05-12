package keys

// GroupMembers builds the cache key for a group's membership Hash.
// Format:
//
//	group:members:{groupID}
//
// The Hash field is the userID; the value is the member's role. The
// UserGroupsService reads this via HGETALL for read-through
// membership lookups. Future role-aware lookups (or membership
// invalidation via Kafka consumers) all use this same key.
//
// Do NOT change the format without coordinating with every cross-
// service producer that writes into this Hash.
func GroupMembers(groupID string) string {
	return "group:members:" + groupID
}
