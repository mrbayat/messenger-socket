// Package syncsenderreceipts orchestrates group:receipts:sync:
// GroupMessagingClient.SyncSenderReceiptStatuses for the session user
// (sender partition). Read-only; no socket fan-out.
package syncsenderreceipts

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (groupmessaging.SyncSenderReceiptsResponse, error)
}

// Command is the validated query input (session identity + cursors).
// Page size is configured on GMS, not passed from the gateway.
type Command struct {
	UserID string
	Groups []groupmessaging.ReceiptSyncCursor
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls SyncSenderReceiptStatuses. Caller must pass validated
// fields. InvalidArgument propagates for BAD_REQUEST; other errs →
// INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (groupmessaging.SyncSenderReceiptsResponse, error) {
	resp, err := s.gms.SyncSenderReceiptStatuses(ctx, groupmessaging.SyncSenderReceiptsRequest{
		UserID: cmd.UserID,
		Groups: cmd.Groups,
	})
	if err != nil {
		return groupmessaging.SyncSenderReceiptsResponse{}, err
	}
	if resp.Items == nil {
		resp.Items = []groupmessaging.SenderReceiptStatusItem{}
	}
	if resp.NextCursors == nil {
		resp.NextCursors = []groupmessaging.ReceiptSyncCursor{}
	}
	return resp, nil
}
