package account

import "errors"

// ErrEmptyUserID is returned by every service method called with an
// empty userID. Validation happens before any I/O so we fail fast.
var ErrEmptyUserID = errors.New("account service: empty user id")
