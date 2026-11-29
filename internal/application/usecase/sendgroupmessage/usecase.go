// Package sendgroupmessage orchestrates the group:send:message Socket.IO
// write: GroupMessagingClient.SendGroupMessage with session identity.
// No member fan-out, DeviceEventStore, or group-service membership
// check — GMS is fence-gated.
package sendgroupmessage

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

// Command is the validated send input (session identity + decoded body).
// MessageType is 1 (body) or 4 (status); Validate already normalized 0→1.
type Command struct {
	UserID                    string
	DeviceID                  string
	GroupID                   string
	ClientMessageID           string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Ciphertext                []byte
	MessageType               int32
	Distributions             []groupmessaging.DeviceEnvelope
}

// Result is the use-case outcome.
//   - Mismatch non-nil → emit group:fence:mismatch (check before AccessDenied / NotFound)
//   - AccessDenied → emit ACCESS_DENIED (e.g. SendNewMessages == false or non-member)
//   - NotFound → emit group:notfound
//   - else Ack → emit group:send:message:ack
type Result struct {
	Ack          groupmessaging.SendResponse
	AccessDenied bool
	NotFound     bool
	Mismatch     *groupmessaging.RosterFence
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls SendGroupMessage. Caller must pass validated fields.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.SendGroupMessage(ctx, groupmessaging.SendRequest{
		GroupID:                   cmd.GroupID,
		ClientMessageID:           cmd.ClientMessageID,
		Epoch:                     cmd.Epoch,
		ParticipantMobileRevision: cmd.ParticipantMobileRevision,
		ParticipantWebRevision:    cmd.ParticipantWebRevision,
		Ciphertext:                cmd.Ciphertext,
		MessageType:               cmd.MessageType,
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
		if errors.Is(err, port.ErrGRPCPermissionDenied) {
			return Result{AccessDenied: true}, nil
		}
		if isSendMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	return Result{Ack: resp}, nil
}

func isSendMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
