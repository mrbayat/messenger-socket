package port

import "context"

import domain "socket-gateway-service/internal/domain/messagestate"

// MessageStateClient is the application-side abstraction over the
// message-state gRPC service.
//
// Note: the gateway currently does not wire a use case for this
// client; this port exists so Phase-2 can introduce a thin use case
// without importing protobufs into application code.
type MessageStateClient interface {
	// GetMessageStates returns persisted per-chat cursors for a user.
	// It returns an empty slice on valid user with no state.
	GetMessageStates(ctx context.Context, userID string) ([]domain.ChatMessageState, error)
}
