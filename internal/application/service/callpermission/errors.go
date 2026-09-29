package callpermission

import "errors"

// ErrEmptyUserID is returned by CanCall when the caller or callee id is
// empty. Validation runs before any I/O.
var ErrEmptyUserID = errors.New("callpermission: empty user id")
