package port

import (
	"context"

	"socket-gateway-service/internal/domain/messagestate"
)

// ChatStatePublisher sends chat-state events to message-state-service.
//
// An ack is two events on two rows, the acking user's and the peer's,
// sent in one batch. The batch is not atomic: on error either event
// may have landed. Sending both again is safe, because the server
// only ever moves a cursor forward.
type ChatStatePublisher interface {
	PublishDelivered(ctx context.Context, ack messagestate.CursorAck) error
	PublishSeen(ctx context.Context, ack messagestate.CursorAck) error
	PublishMessageNew(ctx context.Context, msg messagestate.MessageNew) error
}
