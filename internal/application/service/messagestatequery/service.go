package messagestatequery

import (
	"context"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	domain "socket-gateway-service/internal/domain/messagestate"
)

type MessageStateQueryService interface {
	GetMessageStates(ctx context.Context, userID string) ([]domain.ChatMessageState, error)
}

type Service struct {
	cache  port.Cache
	client port.MessageStateClient
}

func NewService(cache port.Cache, client port.MessageStateClient) *Service {
	return &Service{cache: cache, client: client}
}

func (s *Service) GetMessageStates(ctx context.Context, userID string) ([]domain.ChatMessageState, error) {
	if userID == "" {
		return nil, ErrEmptyUserID
	}

	fields, err := s.cache.HGetAll(ctx, keys.MessageState(userID))
	if err != nil {
		return nil, err
	}
	if len(fields) > 0 {
		return parseCursors(fields), nil
	}
	return s.client.GetMessageStates(ctx, userID)
}

var _ MessageStateQueryService = (*Service)(nil)
