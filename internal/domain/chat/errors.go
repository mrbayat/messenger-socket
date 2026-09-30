// Package chat holds the gateway's chat-domain types and validation
// errors. Pure Go — no infrastructure imports.
package chat

import "errors"

// Validation errors for chat-domain inputs. Surfaced before any I/O
// so a bad caller fails fast.
var (
	// ErrEmptyReceiverID is returned for DIRECT chat operations whose
	// payload omits the receiver id.
	ErrEmptyReceiverID = errors.New("chat: empty receiver id (required for DIRECT)")

	// ErrInvalidChatType is returned when ChatType.IsValid() rejects
	// the supplied value.
	ErrInvalidChatType = errors.New("chat: invalid chat type")

	// ErrInvalidMessageType is returned when MessageType.IsValid()
	// rejects the supplied value (after applying the empty-string
	// default).
	ErrInvalidMessageType = errors.New("chat: invalid message type")
)
