package port

import (
	"context"

	"socket-gateway-service/internal/domain/messagestate"
)

type MessageStatePublisher interface {
	PublishSeen(ctx context.Context, id string, msg messagestate.SeenMessage) error
	PublishDelivered(ctx context.Context, id string, msg messagestate.DeliveredMessage) error
}
