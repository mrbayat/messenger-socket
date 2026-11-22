// Package ackgroupmessagedelivered orchestrates group:message:delivered:
// GroupMessagingClient.AckGroupMessageDelivered for the session user
// over a batch of body message ids. Item-level outcomes ride on the
// success response; this use case does not fan out sockets.
package ackgroupmessagedelivered

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated ack input (session identity + unique message ids).
type Command struct {
	UserID     string
	DeviceID   string
	GroupID    string
	MessageIDs []string
}

// Result is the use-case outcome. Items is never nil on success.
type Result struct {
	Items []groupmessaging.AckDeliveredItem
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls AckGroupMessageDelivered. Caller must pass validated
// fields. InvalidArgument propagates for BAD_REQUEST; other errs →
// INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.AckGroupMessageDelivered(ctx, groupmessaging.AckDeliveredRequest{
		GroupID:    cmd.GroupID,
		MessageIDs: cmd.MessageIDs,
		UserID:     cmd.UserID,
		DeviceID:   cmd.DeviceID,
	})
	if err != nil {
		return Result{}, err
	}
	items := resp.Items
	if items == nil {
		items = []groupmessaging.AckDeliveredItem{}
	}
	return Result{Items: items}, nil
}
