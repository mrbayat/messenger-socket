package presenceresolver

import "errors"

// ErrEmptyUserID is returned by Resolve for empty viewer or target
// ids. Validation errors are the ONLY errors this service returns —
// downstream errors from CanViewLastSeen / GetUserPresence are folded
// into the hidden-shape ResolvedPresence per the resolver's contract.
// See package doc on resolver.go for the full rationale.
var ErrEmptyUserID = errors.New("presenceresolver: empty user id")
