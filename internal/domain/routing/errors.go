package routing

import "errors"

// Domain sentinel errors. Callers branch on these with errors.Is; they never
// carry transport detail.
var (
	ErrInvalidUserID   = errors.New("routing: invalid user id")
	ErrInvalidDeviceID = errors.New("routing: invalid device id")
	ErrInvalidSocketID = errors.New("routing: invalid socket id")
	ErrInvalidNodeID   = errors.New("routing: invalid node id")
	ErrInvalidEpoch    = errors.New("routing: invalid epoch (must be > 0)")
	ErrEmptyMessageID  = errors.New("routing: empty message id")
	ErrNoRecipients    = errors.New("routing: no recipients")
)
