// Package markgroupread orchestrates the group:read:mark Socket.IO write:
// GroupMessagingClient.MarkGroupRead for the session user. The client
// supplies the watermark (TIMEUUID); GMS stores it forward-only and
// echoes the watermark now in force. There is no owner check, no fence,
// and no existence check. This is not clear-chat, hide, or a read
// receipt to other members.
package markgroupread

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated mark-read input (session user + group + id).
type Command struct {
	UserID            string
	GroupID           string
	LastReadMessageID string
}

// Result is the stored watermark echoed by GMS.
type Result struct {
	LastReadMessageID string
	LastReadAtMs      int64
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls MarkGroupRead. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.MarkGroupRead(ctx, groupmessaging.MarkReadRequest{
		GroupID:           cmd.GroupID,
		UserID:            cmd.UserID,
		LastReadMessageID: cmd.LastReadMessageID,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{
		LastReadMessageID: resp.LastReadMessageID,
		LastReadAtMs:      resp.LastReadAtMs,
	}, nil
}
