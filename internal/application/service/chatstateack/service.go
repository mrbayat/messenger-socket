// Package chatstateack records direct-chat delivered/seen acks: it
// suppresses acks the user's own devices already made, and publishes
// the rest to message-state-service.
package chatstateack

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

type Kind int

const (
	Delivered Kind = iota + 1
	Seen
)

func (k Kind) String() string {
	switch k {
	case Delivered:
		return "delivered"
	case Seen:
		return "seen"
	default:
		return fmt.Sprintf("Kind(%d)", int(k))
	}
}

// checkTimeout bounds the duplicate check on the ack path. The message
// state connection has one circuit breaker that counts
// DEADLINE_EXCEEDED, so a deadline tight enough to time out a healthy
// server would open the breaker for IDENTIFY too. GetChatState is one
// Redis read on the server; 250ms is far above its normal latency.
const checkTimeout = 250 * time.Millisecond

// Recorder records one device ack and reports whether it moved the
// user's cursor. Only an ack that moved the cursor is published and
// shown to the sender.
type Recorder interface {
	Record(ctx context.Context, kind Kind, ack messagestate.CursorAck) bool
}

type Service struct {
	states       port.ChatStateClient
	pub          port.ChatStatePublisher
	checkTimeout time.Duration
}

func NewService(states port.ChatStateClient, pub port.ChatStatePublisher) *Service {
	return &Service{states: states, pub: pub, checkTimeout: checkTimeout}
}

func (s *Service) Record(ctx context.Context, kind Kind, ack messagestate.CursorAck) bool {
	if kind != Delivered && kind != Seen {
		panic(fmt.Sprintf("chatstateack: invalid Kind %d", int(kind)))
	}

	if !s.advanced(ctx, kind, ack) {
		return false
	}

	// Best-effort: on failure the next ack in this chat carries a newer
	// msgId and covers this one, since the server only moves cursors
	// forward.
	var err error
	if kind == Delivered {
		err = s.pub.PublishDelivered(ctx, ack)
	} else {
		err = s.pub.PublishSeen(ctx, ack)
	}
	if err != nil {
		s.warn(ctx, "chat-state ack: publish failed", kind, ack, err)
	}
	return true
}

// advanced asks whether one of the user's own devices already acked
// ack.MsgID or later. Every published ack writes the user's row and
// the peer's together, so an ack already on my row has already reached
// the sender. A failed check counts as advanced (fail-open): the
// server keeps cursors monotonic, and dropping the ack instead could
// leave the sender without a tick for good.
func (s *Service) advanced(ctx context.Context, kind Kind, ack messagestate.CursorAck) bool {
	checkCtx, cancel := context.WithTimeout(ctx, s.checkTimeout)
	state, err := s.states.GetChatState(checkCtx, ack.UserID, ack.ChatID)
	cancel()
	if err != nil {
		s.warn(ctx, "chat-state ack: duplicate check failed; publishing anyway", kind, ack, err)
		return true
	}

	current := state.MyDeliveredMsgID
	if kind == Seen {
		current = state.MySeenMsgID
	}
	duplicate := current != "" && domainuuid.CompareV7(ack.MsgID, current) <= 0
	return !duplicate
}

func (s *Service) warn(ctx context.Context, msg string, kind Kind, ack messagestate.CursorAck, err error) {
	slog.WarnContext(ctx, msg,
		slog.String("kind", kind.String()),
		slog.String("user_id", ack.UserID),
		slog.String("chat_id", ack.ChatID),
		slog.String("msg_id", ack.MsgID),
		slog.Any("err", err),
	)
}

var _ Recorder = (*Service)(nil)
