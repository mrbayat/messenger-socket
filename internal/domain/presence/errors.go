package presence

import "errors"

// Domain-level error sentinels for the presence service. Callers branch
// on these via errors.Is so the service never has to leak storage
// driver types or status codes.
var (
	// ErrChatTypeNotSupported is returned when a method is called with
	// a ChatType that the gateway does not yet implement (Phase 9
	// supports only ChatTypeDirect).
	ErrChatTypeNotSupported = errors.New("presence: chat type not supported")

	// ErrSessionNotActive is returned by Refresh when the session has
	// already expired (no key in the cache). Surfacing this rather than
	// silently no-op'ing lets callers tell "I refreshed an active
	// session" from "the session was already gone".
	ErrSessionNotActive = errors.New("presence: session not active")

	// ErrEmptyUserID is returned when a method is called with an empty
	// user id. Validated before any I/O.
	ErrEmptyUserID = errors.New("presence: empty user id")

	// ErrEmptyChatID is returned when a method is called with an empty
	// chat id. Validated before any I/O.
	ErrEmptyChatID = errors.New("presence: empty chat id")
)
