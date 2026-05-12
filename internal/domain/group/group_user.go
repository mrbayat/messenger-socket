// Package group holds the gateway's group-membership domain types.
// Pure Go — no infrastructure imports, no protobuf types.
package group

// GroupUser is a single membership entry: the user and their role
// inside the group. Returned by UserGroupsClient.GetGroupUsers; the
// adapter translates from the generated proto type into this
// Go-native value so the application layer never sees pb.* types.
type GroupUser struct {
	UserID string
	Role   string
}
