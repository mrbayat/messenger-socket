package messagestatecursor

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Kind string

const (
	KindDelivered Kind = "delivered"
	KindSeen      Kind = "seen"
)

type CursorChecker interface {
	IsAdvanced(ctx context.Context, userID, chatID string, kind Kind, newCursor string) (bool, error)
}

type Service struct {
	cache port.Cache
}

func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

func (s *Service) IsAdvanced(ctx context.Context, userID, chatID string, kind Kind, newCursor string) (bool, error) {
	if userID == "" || chatID == "" || newCursor == "" {
		return false, fmt.Errorf("message-state cursor: userID, chatID, and newCursor are required")
	}

	field := fieldForKind(kind, chatID)
	if field == "" {
		return false, fmt.Errorf("message-state cursor: unknown kind %q", kind)
	}

	fields, err := s.cache.HGetAll(ctx, keys.MessageState(userID))
	if err != nil {
		return false, fmt.Errorf("message-state cursor: hgetall: %w", err)
	}

	stored := fields[field]
	if stored == "" {
		return true, nil
	}
	return domainuuid.CompareV7(newCursor, stored) > 0, nil
}

func fieldForKind(kind Kind, chatID string) string {
	switch kind {
	case KindDelivered:
		return keys.MessageStateDeliveredField(chatID)
	case KindSeen:
		return keys.MessageStateSeenField(chatID)
	default:
		return ""
	}
}

var _ CursorChecker = (*Service)(nil)
