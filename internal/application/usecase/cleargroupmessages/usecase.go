// Package cleargroupmessages orchestrates the group:clear:chat Socket.IO
// write (clear chat for me): GroupMessagingClient.ClearGroupMessages for
// the session user. GMS stores one forward-only personal watermark; there
// is no owner check, no fence, and no existence check. The usecase
// persists only; the handler routes the ack after success. This is not
// per-id hide or delete-for-everyone.
package cleargroupmessages

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command) (Result, error)
}

// Command is the validated clear input (session identity + group).
type Command struct {
	UserID   string
	DeviceID string
	GroupID  string
}

// Result is the stored watermark echoed by GMS.
type Result struct {
	ClearedBefore string
	ClearedAtMs   int64
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls ClearGroupMessages. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.ClearGroupMessages(ctx, groupmessaging.ClearRequest{
		GroupID:  cmd.GroupID,
		UserID:   cmd.UserID,
		DeviceID: cmd.DeviceID,
	})
	if err != nil {
		return Result{}, err
	}
	return Result{ClearedBefore: resp.ClearedBefore, ClearedAtMs: resp.ClearedAtMs}, nil
}
