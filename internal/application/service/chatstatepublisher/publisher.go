// Package chatstatepublisher publishes chat-state events to
// message-state-service on messaging.TopicMessageState.
package chatstatepublisher

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/domain/messaging"
)

const serviceName = "socket-gateway-service"

// cursorEvent is the envelope data, field for field the server's
// chatstate.CursorEvent. deviceId must be absent, not empty, on
// chat-peer-* and chat-message-new.
type cursorEvent struct {
	UserID   string `json:"userId"`
	ChatID   string `json:"chatId"`
	MsgID    string `json:"msgId"`
	DeviceID string `json:"deviceId,omitempty"`
}

type Service struct {
	kafka port.KafkaBatchPublisher
	now   func() time.Time
}

func NewService(kafka port.KafkaBatchPublisher) *Service {
	return &Service{kafka: kafka, now: time.Now}
}

// PublishDelivered implements port.ChatStatePublisher.
func (s *Service) PublishDelivered(ctx context.Context, ack messagestate.CursorAck) error {
	return s.publishAck(ctx, "delivered", messaging.ActionChatSelfDelivered, messaging.ActionChatPeerDelivered, ack)
}

// PublishSeen implements port.ChatStatePublisher.
func (s *Service) PublishSeen(ctx context.Context, ack messagestate.CursorAck) error {
	return s.publishAck(ctx, "seen", messaging.ActionChatSelfSeen, messaging.ActionChatPeerSeen, ack)
}

// PublishMessageNew implements port.ChatStatePublisher.
func (s *Service) PublishMessageNew(ctx context.Context, msg messagestate.MessageNew) error {
	if err := required(
		"receiverId", msg.ReceiverID,
		"chatId", msg.ChatID,
		"msgId", msg.MsgID,
	); err != nil {
		return err
	}

	m, err := s.message(messaging.ActionChatMessageNew, cursorEvent{UserID: msg.ReceiverID, ChatID: msg.ChatID, MsgID: msg.MsgID})
	if err != nil {
		return err
	}
	if err := s.kafka.PublishBatch(ctx, []port.KafkaMessage{m}); err != nil {
		return fmt.Errorf("chat-state publish message-new: %w", err)
	}
	return nil
}

// publishAck sends the acking user's self event and the peer's event
// in one batch: each lands on its owner's row. With ack.SkipPeer only
// the self event is sent.
func (s *Service) publishAck(ctx context.Context, kind, selfAction, peerAction string, ack messagestate.CursorAck) error {
	if err := required(
		"userId", ack.UserID,
		"deviceId", ack.DeviceID,
		"peerId", ack.PeerID,
		"chatId", ack.ChatID,
		"msgId", ack.MsgID,
	); err != nil {
		return err
	}

	self, err := s.message(selfAction, cursorEvent{UserID: ack.UserID, ChatID: ack.ChatID, MsgID: ack.MsgID, DeviceID: ack.DeviceID})
	if err != nil {
		return err
	}
	msgs := []port.KafkaMessage{self}
	if !ack.SkipPeer {
		peer, err := s.message(peerAction, cursorEvent{UserID: ack.PeerID, ChatID: ack.ChatID, MsgID: ack.MsgID})
		if err != nil {
			return err
		}
		msgs = append(msgs, peer)
	}
	if err := s.kafka.PublishBatch(ctx, msgs); err != nil {
		return fmt.Errorf("chat-state publish %s: %w", kind, err)
	}
	return nil
}

// message builds one record. The key is read from ev.UserID, the same
// value as data.userId: the server dead-letters a record whose key and
// data.userId differ.
func (s *Service) message(action string, ev cursorEvent) (port.KafkaMessage, error) {
	payload, err := json.Marshal(messaging.KafkaEnvelope[cursorEvent]{
		ID:        action + ":" + ev.MsgID,
		Action:    action,
		Data:      ev,
		Timestamp: s.now().UTC(),
		Metadata:  messaging.KafkaMetadata{Service: serviceName},
	})
	if err != nil {
		return port.KafkaMessage{}, fmt.Errorf("chat-state publish %s: marshal: %w", action, err)
	}
	return port.KafkaMessage{Topic: messaging.TopicMessageState, AggregateID: ev.UserID, Payload: payload}, nil
}

// required takes name/value pairs and reports the first empty value.
func required(pairs ...string) error {
	for i := 0; i+1 < len(pairs); i += 2 {
		if pairs[i+1] == "" {
			return errors.New("chat-state publish: " + pairs[i] + " is required")
		}
	}
	return nil
}

var _ port.ChatStatePublisher = (*Service)(nil)
