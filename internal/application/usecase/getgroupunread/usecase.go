// Package getgroupunread orchestrates the group:unread:get Socket.IO
// read: GroupMessagingClient.GetGroupUnread for the session user over
// the groups the client named. GMS derives each count at read time from
// the user's read floor and omits any group the user is not an active
// member of, so the result can be shorter than the request. Writes
// nothing — this is not mark-read, clear, or hide.
package getgroupunread

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated unread input: session identity + groups.
type Command struct {
	UserID   string
	DeviceID string
	GroupIDs []string
}

// Result holds one item per authorized group, in request order.
type Result struct {
	Items []groupmessaging.GroupUnreadItem
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls GetGroupUnread. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.GetGroupUnread(ctx, groupmessaging.UnreadRequest{
		UserID:   cmd.UserID,
		DeviceID: cmd.DeviceID,
		GroupIDs: cmd.GroupIDs,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{Items: resp.Items}, nil
}
