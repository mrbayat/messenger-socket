// Package listgroupmessages orchestrates the group:messages:list
// Socket.IO read: GroupMessagingClient.ListGroupMessages for the
// session user in one group. GMS returns one newest-first page after
// join/clear/hide/delete. A miss (unknown / not a member / destroyed)
// is NotFound — the handler emits group:notfound. Writes nothing.
package listgroupmessages

import (
	"context"
	"errors"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated list input: session identity + one group + page.
type Command struct {
	UserID          string
	DeviceID        string
	GroupID         string
	BeforeMessageID string
	Limit           int32
}

// Result is the use-case outcome. NotFound means emit group:notfound.
// Items is never nil on success.
type Result struct {
	Items    []groupmessaging.ListItem
	HasMore  bool
	NotFound bool
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls ListGroupMessages. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.ListGroupMessages(ctx, groupmessaging.ListRequest{
		UserID:          cmd.UserID,
		DeviceID:        cmd.DeviceID,
		GroupID:         cmd.GroupID,
		BeforeMessageID: cmd.BeforeMessageID,
		Limit:           cmd.Limit,
	})
	if err != nil {
		if isListMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	items := resp.Items
	if items == nil {
		items = []groupmessaging.ListItem{}
	}
	return Result{Items: items, HasMore: resp.HasMore}, nil
}

func isListMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCPermissionDenied) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
