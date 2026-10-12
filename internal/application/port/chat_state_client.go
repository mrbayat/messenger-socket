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
}
