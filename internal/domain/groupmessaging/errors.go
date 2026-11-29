package groupmessaging

import "errors"

// ErrFenceMismatch is the sentinel wrapped by FenceMismatchError.
// Callers use errors.Is(err, ErrFenceMismatch).
var ErrFenceMismatch = errors.New("group messaging: roster fence mismatch")

// ErrGroupNotFound is wrapped around port.ErrGRPCNotFound when GMS v2
// returns codes.NotFound specifically because the group does not exist
// or the caller is not an active member (as opposed to a missing
// message or receipt summary).
var ErrGroupNotFound = errors.New("group messaging: group not found")

// FenceMismatchError carries the server's current RosterFence when a
// write (send / put-keys / edit) is rejected for a fence mismatch.
// Callers use errors.As(err, **FenceMismatchError).
type FenceMismatchError struct {
	Fence RosterFence
}

func (e *FenceMismatchError) Error() string {
	return ErrFenceMismatch.Error()
}

func (e *FenceMismatchError) Unwrap() error {
	return ErrFenceMismatch
}
