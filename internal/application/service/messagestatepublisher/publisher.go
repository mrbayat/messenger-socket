package messagestatepublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/domain/messaging"
)

type Service struct {
	publisher port.KafkaPublisher
}

func NewService(publisher port.KafkaPublisher) *Service {
	return &Service{publisher: publisher}
}

func (s *Service) PublishSeen(ctx context.Context, id string, msg messagestate.SeenMessage) error {
	if msg.UserID == "" {
		return errors.New("message-state publish: userID is required")
	}
	return s.publish(ctx, id, messaging.ActionMessageSeen, msg.UserID, msg)
}

func (s *Service) PublishDelivered(ctx context.Context, id string, msg messagestate.DeliveredMessage) error {
	if msg.UserID == "" {
		return errors.New("message-state publish: userID is required")
	}
	return s.publish(ctx, id, messaging.ActionMessageDelivered, msg.UserID, msg)
}

func (s *Service) publish(ctx context.Context, id, action, key string, data any) error {
	env := messaging.KafkaEnvelope[any]{
		ID:        id,
		Action:    action,
		Data:      data,
		Timestamp: time.Now().UTC(),
		Metadata: messaging.KafkaMetadata{
			Service: "socket-gateway-service",
		},
	}

	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("message-state publish: marshal: %w", err)
	}

	if err := s.publisher.Publish(ctx, messaging.TopicMessageState, key, payload); err != nil {
		slog.Error("message-state publish failed",
			"category", "KAFKA",
			"subCategory", "MESSAGE_STATE",
			"action", action,
			"key", key,
			"error", err.Error(),
		)
		return err
	}

	return nil
}

var _ port.MessageStatePublisher = (*Service)(nil)
