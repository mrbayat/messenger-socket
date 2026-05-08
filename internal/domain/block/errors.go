package block

import "errors"

// Validation errors for the block-graph surface. Surfaced before any
// I/O so a bad caller fails fast.
//
// Two sentinels suffice: one for any user-id-shaped argument
// (including blockerID — semantically a user id), and one specifically
// for the IsBlocked target so callers can tell which side was empty.
var (
	ErrEmptyUserID    = errors.New("block: empty user id")
	ErrEmptyBlockedID = errors.New("block: empty blocked id")
)
