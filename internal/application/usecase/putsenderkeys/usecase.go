// Package putsenderkeys orchestrates the group:keys:put Socket.IO
// write: GroupMessagingClient.PutSenderKeys with session identity.
// SKDM upsert without a chat message; fence-gated like send. No
// recipient push, DeviceEventStore, or group-service membership check.
package putsenderkeys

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

// Command is the validated put input (session identity + decoded body).
type Command struct {
	UserID                    string
	DeviceID                  string
	GroupID                   string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Distributions             []groupmessaging.DeviceEnvelope
}

// Result is the use-case outcome.
//   - Mismatch non-nil → emit group:fence:mismatch (check before NotFound)
//   - NotFound → emit group:notfound
//   - else Ack → emit group:keys:put:ack
type Result struct {
	Ack      groupmessaging.PutSenderKeysResponse
	NotFound bool
	Mismatch *groupmessaging.RosterFence
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls PutSenderKeys. Caller must pass validated fields.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.PutSenderKeys(ctx, groupmessaging.PutSenderKeysRequest{
		GroupID:                   cmd.GroupID,
		Epoch:                     cmd.Epoch,
		ParticipantMobileRevision: cmd.ParticipantMobileRevision,
		ParticipantWebRevision:    cmd.ParticipantWebRevision,
		Distributions:             cmd.Distributions,
		SenderUserID:              cmd.UserID,
		SenderDeviceID:            cmd.DeviceID,
	})
	if err != nil {
		var mismatch *groupmessaging.FenceMismatchError
		if errors.As(err, &mismatch) {
			fence := mismatch.Fence
			return Result{Mismatch: &fence}, nil
		}
		if isPutMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	return Result{Ack: resp}, nil
}

func isPutMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCPermissionDenied) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
