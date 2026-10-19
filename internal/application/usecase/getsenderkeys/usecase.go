// Package getsenderkeys orchestrates the group:keys:get Socket.IO
// read: GroupMessagingClient.GetSenderKeys with session identity.
// Hits only; a missing SKDM is omitted, not group:notfound.
package getsenderkeys

import (
	"context"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, userID, deviceID string, queries []groupmessaging.SenderKeyQuery) (Result, error)
}

// Result holds the GMS hits. Keys is never nil.
type Result struct {
	Keys []groupmessaging.SenderKeyRecord
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls GetSenderKeys. Caller must pass validated fields.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
// An empty Keys slice is success, not NotFound.
func (s *Service) Execute(ctx context.Context, userID, deviceID string, queries []groupmessaging.SenderKeyQuery) (Result, error) {
	resp, err := s.gms.GetSenderKeys(ctx, groupmessaging.GetSenderKeysRequest{
		RecipientUserID:   userID,
		RecipientDeviceID: deviceID,
		Queries:           queries,
	})
	if err != nil {
		return Result{}, err
	}
	keys := resp.Keys
	if keys == nil {
		keys = []groupmessaging.SenderKeyRecord{}
	}
	return Result{Keys: keys}, nil
}
