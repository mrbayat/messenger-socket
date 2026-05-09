package contact

import "errors"

// Validation errors for the contact-graph surface. Surfaced before any
// I/O so a bad caller fails fast.
var (
	ErrEmptyUserID        = errors.New("contact: empty user id")
	ErrEmptyTargetUserID  = errors.New("contact: empty target user id")
	ErrInvalidContactType = errors.New("contact: invalid contact type")
)
