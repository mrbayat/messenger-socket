// Package deletegroupmessage orchestrates the group:delete:message
// Socket.IO write: GroupMessagingClient.DeleteGroupMessage (batch of
// 1..30 targets) with session identity. GMS appends one DELETE control
// row per owned body; there is no fence check, no member fan-out, and
// no group-service call. This deletes messages, not the group.
package deletegroupmessage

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

// Command is the validated delete input (session identity + unique
// target ids).
type Command struct {
	UserID           string
	DeviceID         string
	GroupID          string
	TargetMessageIDs []string
}

// Result is the use-case outcome.
//   - AccessDenied → emit ACCESS_DENIED (nothing was written)
//   - FailedIDs non-empty → emit group:message:notfound
//   - else → emit group:delete:message:ack {groupId, targetMessageIds}
type Result struct {
	DeletedIDs   []string
	FailedIDs    []string
	AccessDenied bool // NOT_MESSAGE_OWNER for any body in the batch
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls DeleteGroupMessage. Caller must pass validated fields.
//
// ErrGRPCPermissionDenied (NOT_MESSAGE_OWNER, whole batch) → AccessDenied.
// Item errors (MESSAGE_NOT_FOUND / control row) become FailedIDs.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.DeleteGroupMessage(ctx, groupmessaging.DeleteRequest{
		GroupID:          cmd.GroupID,
		TargetMessageIDs: cmd.TargetMessageIDs,
		SenderUserID:     cmd.UserID,
		SenderDeviceID:   cmd.DeviceID,
	})
	if err != nil {
		if errors.Is(err, port.ErrGRPCPermissionDenied) {
			return Result{AccessDenied: true}, nil
		}
		return Result{}, err
	}
	failed := groupmessaging.FailedDeleteTargets(resp.Items)
	if len(failed) > 0 {
		return Result{FailedIDs: failed}, nil
	}
	deleted := make([]string, 0, len(resp.Items))
	for _, it := range resp.Items {
		deleted = append(deleted, it.TargetMessageID)
	}
	if len(deleted) == 0 {
		deleted = cmd.TargetMessageIDs
	}
	return Result{DeletedIDs: deleted}, nil
}
