package groupinfo

import "errors"

// ErrEmptyGroupID is returned by GetGroupInfo when groupID is empty.
// Validation happens before any I/O so we fail fast.
var ErrEmptyGroupID = errors.New("groupinfo service: empty group id")
