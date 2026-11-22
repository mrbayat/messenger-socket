// Package hidegroupmessage orchestrates the group:delete:message:me
// Socket.IO write (delete-for-me): GroupMessagingClient.HideGroupMessages
// for the session user. GMS stores personal hide rows only; there is no
// owner check, no fence, no existence check, and no fan-out. This is not
// delete-for-everyone (group:delete:message).
package hidegroupmessage

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated hide input (session identity + unique target ids).
type Command struct {
	UserID           string
	DeviceID         string
	GroupID          string
	TargetMessageIDs []string
}

// Result is the use-case outcome. HiddenIDs is never nil on success.
type Result struct {
	HiddenIDs []string
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls HideGroupMessages. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.HideGroupMessages(ctx, groupmessaging.HideRequest{
		GroupID:          cmd.GroupID,
		TargetMessageIDs: cmd.TargetMessageIDs,
		UserID:           cmd.UserID,
		DeviceID:         cmd.DeviceID,
	})
	if err != nil {
		return Result{}, err
	}
	hidden := resp.TargetMessageIDs
	if len(hidden) == 0 {
		hidden = cmd.TargetMessageIDs
	}
	return Result{HiddenIDs: hidden}, nil
}
