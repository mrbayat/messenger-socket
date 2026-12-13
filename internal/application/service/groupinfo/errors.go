package groupinfo

import "errors"

// ErrEmptyGroupID is returned by GetGroupMemberIDs when groupID is empty.
// Validation happens before any I/O so we fail fast.
var ErrEmptyGroupID = errors.New("groupinfo service: empty group id")

// ErrEmptyUserID is returned by ListUserGroups / ListUserActiveGroups /
// GetUserGroupsVersion when userID is empty. Validation happens before
// any I/O so we fail fast.
var ErrEmptyUserID = errors.New("groupinfo service: empty user id")
