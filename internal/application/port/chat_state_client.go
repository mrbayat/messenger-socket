package port

import (
	"context"

	"socket-gateway-service/internal/domain/messagestate"
)

// ChatStateClient is the application-side abstraction over
// message-state-service's ChatStateService. Errors are the port's
// ErrGRPC* sentinels (wrapped), so callers can tell a timeout or an
// unavailable server from a bad request without importing grpc.
type ChatStateClient interface {
	// GetChatStates returns the user's chats, or only those changed
	// strictly after updatedAfterMs. Zero means a full read. States is
	// never nil: an empty answer is an empty slice.
	GetChatStates(ctx context.Context, userID string, updatedAfterMs int64) (messagestate.ChatStatesPage, error)

	// GetChatState returns one chat. A chat with no recorded state is
	// not an error: the result carries only ChatID, every other field
	// empty or zero.
	GetChatState(ctx context.Context, userID, chatID string) (messagestate.ChatState, error)

	// DeleteChatState removes one chat's state for one user from the
	// server's cache and durable storage. A chat that was already gone is
	// success, so a retry after an unknown outcome is safe.
	DeleteChatState(ctx context.Context, userID, chatID string) error

	// PinChatMessage adds one pinned message on the sender's and
	// receiver's chat-state rows. Pinning a message that is already
	// pinned is success, so a retry of the same arguments is safe.
	PinChatMessage(ctx context.Context, chatID, messageID, senderUserID, receiverUserID string) error

	// UnpinChatMessage removes that one message from the sender's row
	// and, when receiverUserID is non-empty, the receiver's row too.
	// Other pins stay. A message that was not pinned is success.
	// receiverUserID may be empty.
	UnpinChatMessage(ctx context.Context, chatID, messageID, senderUserID, receiverUserID string) error

	// LockChat sets locked=true on that user's chat-state row only.
	// Already locked is success.
	LockChat(ctx context.Context, userID, chatID string) error

	// UnlockChat sets locked=false on that user's chat-state row only.
	// Not locked is success.
	UnlockChat(ctx context.Context, userID, chatID string) error

	// SetChatArchived sets whether this user has archived the chat.
	// Setting the same value again is success.
	SetChatArchived(ctx context.Context, userID, chatID string, archived bool) error

	// SetChatPinned sets whether this user has pinned the chat itself
	// in their chat list (not a pinned message). Setting the same
	// value again is success.
	SetChatPinned(ctx context.Context, userID, chatID string, pinned bool) error
}
