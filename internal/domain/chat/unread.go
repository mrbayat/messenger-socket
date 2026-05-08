// Package chat holds the gateway's chat-domain types and validation
// errors. Pure Go — no infrastructure imports.
package chat

import "errors"

// Validation errors for the unread-counter surface. Surfaced before
// any I/O so a bad caller fails fast.
var (
	ErrEmptyUserID = errors.New("chat: empty user id")
	ErrEmptyChatID = errors.New("chat: empty chat id")
)
