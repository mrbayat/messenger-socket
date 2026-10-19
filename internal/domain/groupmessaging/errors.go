package groupmessaging

import "errors"

// ErrFenceMismatch is the sentinel wrapped by FenceMismatchError.
// Callers use errors.Is(err, ErrFenceMismatch).
var ErrFenceMismatch = errors.New("group messaging: roster fence mismatch")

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
