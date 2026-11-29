// Package getgroupmessageinfo orchestrates group:message:info:
// GroupMessagingClient.GetGroupMessageReceipts for the session user
// (must be the message sender) on one body message. Read-only; no
// socket fan-out.
package getgroupmessageinfo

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

// Command is the validated query input (session identity + one message).
type Command struct {
	UserID    string
	DeviceID  string
	GroupID   string
	MessageID string
}

// Result is the use-case outcome. At most one flag is set on a miss:
//   - AccessDenied → emit ACCESS_DENIED (not the message sender)
//   - MessageMiss → emit group:message:notfound
//   - NotFound → emit group:notfound
//
// Receipts is never nil on success.
type Result struct {
	MessageID    string
	Receipts     []groupmessaging.ReceiptEntry
	NotFound     bool
	MessageMiss  bool
	AccessDenied bool
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls GetGroupMessageReceipts. Caller must pass validated
// fields. InvalidArgument propagates for BAD_REQUEST; other errs →
// INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.GetGroupMessageReceipts(ctx, groupmessaging.ReceiptsRequest{
		GroupID:   cmd.GroupID,
		MessageID: cmd.MessageID,
		UserID:    cmd.UserID,
		DeviceID:  cmd.DeviceID,
	})
	if err != nil {
		switch {
		case errors.Is(err, port.ErrGRPCPermissionDenied):
			return Result{AccessDenied: true}, nil
		case errors.Is(err, groupmessaging.ErrGroupNotFound):
			return Result{NotFound: true}, nil
		case errors.Is(err, port.ErrGRPCNotFound):
			return Result{MessageMiss: true}, nil
		case errors.Is(err, port.ErrGRPCFailedPrecondition):
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	receipts := resp.Receipts
	if receipts == nil {
		receipts = []groupmessaging.ReceiptEntry{}
	}
	return Result{MessageID: resp.MessageID, Receipts: receipts}, nil
}
