// Package messagestate is the gateway's adapter for message-state-service's
// ChatStateService. It applies a per-call timeout and maps gRPC errors via
// grpcinfra.MapError, so application code never imports grpc packages.
package messagestate

import (
	"context"
	"errors"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/infrastructure/config"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	grpcpb "socket-gateway-service/internal/infrastructure/grpc/gen/message_state/v1"
	"socket-gateway-service/internal/infrastructure/grpc/manager"
)

// ChatStateClient implements port.ChatStateClient over the shared
// message-state connection (API key, retry and circuit breaker come from
// the connection manager).
type ChatStateClient struct {
	stub    grpcpb.ChatStateServiceClient
	timeout time.Duration
}

// NewChatStateClient builds the adapter on the message-state connection
// of the shared gRPC connection manager.
func NewChatStateClient(m *manager.ConnectionManager, cfg config.GRPCConfig) (*ChatStateClient, error) {
	if m == nil {
		return nil, errors.New("chat-state client: connection manager is required")
	}

	conn, err := m.Get(manager.MessageState)
	if err != nil {
		return nil, fmt.Errorf("chat-state client: %w", err)
	}

	return &ChatStateClient{
		stub:    grpcpb.NewChatStateServiceClient(conn),
		timeout: cfg.MessageState.Timeout,
	}, nil
}

// withTimeout keeps a caller's deadline as is: a caller that set a
// shorter budget must not get a longer one here.
func (c *ChatStateClient) withTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, c.timeout)
}

// GetChatStates implements port.ChatStateClient.
func (c *ChatStateClient) GetChatStates(ctx context.Context, userID string, updatedAfterMs int64) (domain.ChatStatesPage, error) {
	if userID == "" {
		return domain.ChatStatesPage{}, fmt.Errorf("%w: GetChatStates: userID is required", port.ErrGRPCInvalidArgument)
	}
	if updatedAfterMs < 0 {
		return domain.ChatStatesPage{}, fmt.Errorf("%w: GetChatStates: updatedAfterMs must not be negative (got %d)", port.ErrGRPCInvalidArgument, updatedAfterMs)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetChatStates(ctx, &grpcpb.GetChatStatesRequest{UserId: userID, UpdatedAfterMs: updatedAfterMs})
	if err != nil {
		return domain.ChatStatesPage{}, grpcinfra.MapError(err)
	}

	src := resp.GetStates()
	states := make([]domain.ChatState, 0, len(src))
	for _, s := range src {
		if s == nil {
			continue
		}
		states = append(states, toDomainChatState(s))
	}
	return domain.ChatStatesPage{States: states, NextUpdatedAfterMs: resp.GetNextUpdatedAfterMs()}, nil
}

// GetChatState implements port.ChatStateClient.
func (c *ChatStateClient) GetChatState(ctx context.Context, userID, chatID string) (domain.ChatState, error) {
	if userID == "" {
		return domain.ChatState{}, fmt.Errorf("%w: GetChatState: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return domain.ChatState{}, fmt.Errorf("%w: GetChatState: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	resp, err := c.stub.GetChatState(ctx, &grpcpb.GetChatStateRequest{UserId: userID, ChatId: chatID})
	if err != nil {
		return domain.ChatState{}, grpcinfra.MapError(err)
	}

	// The server always returns a state, empty for a chat it has never
	// recorded. A missing or mismatched one is a broken answer, and must
	// not read as "no device acked yet".
	s := resp.GetState()
	if s == nil {
		return domain.ChatState{}, fmt.Errorf("%w: GetChatState: response has no state for chat %q", port.ErrGRPCInternal, chatID)
	}
	if s.GetChatId() != chatID {
		return domain.ChatState{}, fmt.Errorf("%w: GetChatState: asked for chat %q, got %q", port.ErrGRPCInternal, chatID, s.GetChatId())
	}
	return toDomainChatState(s), nil
}

// DeleteChatState implements port.ChatStateClient.
func (c *ChatStateClient) DeleteChatState(ctx context.Context, userID, chatID string) error {
	if userID == "" {
		return fmt.Errorf("%w: DeleteChatState: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return fmt.Errorf("%w: DeleteChatState: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.DeleteChatState(ctx, &grpcpb.DeleteChatStateRequest{UserId: userID, ChatId: chatID}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// PinChatMessage implements port.ChatStateClient.
func (c *ChatStateClient) PinChatMessage(ctx context.Context, chatID, messageID, senderUserID, receiverUserID string) error {
	if chatID == "" {
		return fmt.Errorf("%w: PinChatMessage: chatID is required", port.ErrGRPCInvalidArgument)
	}
	if messageID == "" {
		return fmt.Errorf("%w: PinChatMessage: messageID is required", port.ErrGRPCInvalidArgument)
	}
	if senderUserID == "" {
		return fmt.Errorf("%w: PinChatMessage: senderUserID is required", port.ErrGRPCInvalidArgument)
	}
	if receiverUserID == "" {
		return fmt.Errorf("%w: PinChatMessage: receiverUserID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.PinChatMessage(ctx, &grpcpb.PinChatMessageRequest{
		ChatId:         chatID,
		MessageId:      messageID,
		SenderUserId:   senderUserID,
		ReceiverUserId: receiverUserID,
	}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// UnpinChatMessage implements port.ChatStateClient.
func (c *ChatStateClient) UnpinChatMessage(ctx context.Context, chatID, messageID, senderUserID, receiverUserID string) error {
	if chatID == "" {
		return fmt.Errorf("%w: UnpinChatMessage: chatID is required", port.ErrGRPCInvalidArgument)
	}
	if messageID == "" {
		return fmt.Errorf("%w: UnpinChatMessage: messageID is required", port.ErrGRPCInvalidArgument)
	}
	if senderUserID == "" {
		return fmt.Errorf("%w: UnpinChatMessage: senderUserID is required", port.ErrGRPCInvalidArgument)
	}
	// receiverUserID may be empty: unpin is still applied for the sender.

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.UnpinChatMessage(ctx, &grpcpb.UnpinChatMessageRequest{
		ChatId:         chatID,
		MessageId:      messageID,
		SenderUserId:   senderUserID,
		ReceiverUserId: receiverUserID,
	}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// LockChat implements port.ChatStateClient.
func (c *ChatStateClient) LockChat(ctx context.Context, userID, chatID string) error {
	if userID == "" {
		return fmt.Errorf("%w: LockChat: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return fmt.Errorf("%w: LockChat: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.LockChat(ctx, &grpcpb.LockChatRequest{UserId: userID, ChatId: chatID}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// UnlockChat implements port.ChatStateClient.
func (c *ChatStateClient) UnlockChat(ctx context.Context, userID, chatID string) error {
	if userID == "" {
		return fmt.Errorf("%w: UnlockChat: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return fmt.Errorf("%w: UnlockChat: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.UnlockChat(ctx, &grpcpb.UnlockChatRequest{UserId: userID, ChatId: chatID}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// SetChatArchived implements port.ChatStateClient.
func (c *ChatStateClient) SetChatArchived(ctx context.Context, userID, chatID string, archived bool) error {
	if userID == "" {
		return fmt.Errorf("%w: SetChatArchived: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return fmt.Errorf("%w: SetChatArchived: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.SetChatArchived(ctx, &grpcpb.SetChatArchivedRequest{
		UserId:   userID,
		ChatId:   chatID,
		Archived: archived,
	}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

// SetChatPinned implements port.ChatStateClient.
func (c *ChatStateClient) SetChatPinned(ctx context.Context, userID, chatID string, pinned bool) error {
	if userID == "" {
		return fmt.Errorf("%w: SetChatPinned: userID is required", port.ErrGRPCInvalidArgument)
	}
	if chatID == "" {
		return fmt.Errorf("%w: SetChatPinned: chatID is required", port.ErrGRPCInvalidArgument)
	}

	ctx, cancel := c.withTimeout(ctx)
	defer cancel()

	if _, err := c.stub.SetChatPinned(ctx, &grpcpb.SetChatPinnedRequest{
		UserId: userID,
		ChatId: chatID,
		Pinned: pinned,
	}); err != nil {
		return grpcinfra.MapError(err)
	}
	return nil
}

func toDomainChatState(s *grpcpb.ChatState) domain.ChatState {
	pinned := s.GetPinnedMsgIds()
	if pinned == nil {
		pinned = []string{}
	}
	return domain.ChatState{
		ChatID:             s.GetChatId(),
		PeerSeenMsgID:      s.GetPeerSeenMsgId(),
		PeerDeliveredMsgID: s.GetPeerDeliveredMsgId(),
		MySeenMsgID:        s.GetMySeenMsgId(),
		MyDeliveredMsgID:   s.GetMyDeliveredMsgId(),
		UnreadCount:        s.GetUnreadCount(),
		PinnedMsgIDs:       pinned,
		Locked:             s.GetLocked(),
		Archived:           s.GetArchived(),
		Pinned:             s.GetPinned(),
	}
}

var _ port.ChatStateClient = (*ChatStateClient)(nil)
