// Package chat holds the gateway's chat-domain types and validation
// errors. Pure Go — no infrastructure imports.
package chat

import "errors"

// Validation errors for chat-domain inputs. Surfaced before any I/O
// so a bad caller fails fast.
var (
	// ErrEmptyUserID is returned for any method called with an empty
	// user id (originator, requester, etc.).
	ErrEmptyUserID = errors.New("chat: empty user id")

	// ErrEmptyChatID is returned for any method called with an empty
	// chat id.
	ErrEmptyChatID = errors.New("chat: empty chat id")

	// ErrEmptyReceiverID is returned for DIRECT chat operations whose
	// payload omits the receiver id.
	ErrEmptyReceiverID = errors.New("chat: empty receiver id (required for DIRECT)")

	// ErrInvalidChatType is returned when ChatType.IsValid() rejects
	// the supplied value.
	ErrInvalidChatType = errors.New("chat: invalid chat type")

	// ErrChatTypeNotSupported is returned when a service method is
	// called with a chat type the gateway does not yet implement
	// (currently only DIRECT is supported across all chat services).
	// Originally lived in presence in Phase 9; moved here in Phase 16.
	ErrChatTypeNotSupported = errors.New("chat: chat type not supported")
)
