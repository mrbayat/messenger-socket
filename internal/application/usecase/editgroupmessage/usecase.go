// Package editgroupmessage orchestrates the group:edit:message Socket.IO
// write: GroupMessagingClient.EditGroupMessage with session identity.
// GMS appends one EDIT control row for an original body; the original is
// untouched. Fence-gated like send. No member fan-out and no
// group-service call.
package editgroupmessage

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

// Command is the validated edit input (session identity + decoded body).
type Command struct {
	UserID                    string
	DeviceID                  string
	GroupID                   string
	TargetMessageID           string
	ClientMessageID           string
	Epoch                     int32
	ParticipantMobileRevision string
	ParticipantWebRevision    string
	Ciphertext                []byte
	Distributions             []groupmessaging.DeviceEnvelope
}

// Result is the use-case outcome. At most one flag (or Mismatch) is set:
//   - Mismatch non-nil → emit group:fence:mismatch
//   - AccessDenied → emit ACCESS_DENIED
//   - MessageMiss → emit group:message:notfound
//   - NotFound → emit group:notfound
//   - else Ack → emit group:edit:message:ack
type Result struct {
	Ack          groupmessaging.EditResponse
	NotFound     bool // group_state miss (FailedPrecondition, no fence)
	MessageMiss  bool // GMS NotFound MESSAGE_NOT_FOUND
	AccessDenied bool // NOT_MESSAGE_OWNER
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

// Execute calls EditGroupMessage. Caller must pass validated fields.
//
// Error mapping (checked in this order):
//   - *FenceMismatchError → Mismatch
//   - ErrGRPCPermissionDenied — NOT_MESSAGE_OWNER → AccessDenied (edit
//     has no membership check, so this is never a group miss)
//   - ErrGRPCNotFound — MESSAGE_NOT_FOUND → MessageMiss
//   - ErrGRPCFailedPrecondition — GROUP_NOT_FOUND → NotFound
//
// InvalidArgument (incl. a control-row target) propagates for
// BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, cmd Command) (Result, error) {
	resp, err := s.gms.EditGroupMessage(ctx, groupmessaging.EditRequest{
		GroupID:                   cmd.GroupID,
		TargetMessageID:           cmd.TargetMessageID,
		ClientMessageID:           cmd.ClientMessageID,
		Epoch:                     cmd.Epoch,
		ParticipantMobileRevision: cmd.ParticipantMobileRevision,
		ParticipantWebRevision:    cmd.ParticipantWebRevision,
		Ciphertext:                cmd.Ciphertext,
		Distributions:             cmd.Distributions,
		SenderUserID:              cmd.UserID,
		SenderDeviceID:            cmd.DeviceID,
	})
	if err != nil {
		var mismatch *groupmessaging.FenceMismatchError
		switch {
		case errors.As(err, &mismatch):
			fence := mismatch.Fence
			return Result{Mismatch: &fence}, nil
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
	return Result{Ack: resp}, nil
}
