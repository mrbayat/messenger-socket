// Package getgroupfence orchestrates the group:fence Socket.IO
// call: GroupMessagingClient.GetGroupFence with session userID and
// deviceID. Membership is GMS-enforced. Read-only: the session device
// must already be registered in group_devices; GetGroupFence never
// writes group_devices. Enumeration-safe misses (unknown group /
// non-member) collapse to NotFound on the wire.
package getgroupfence

import (
	"context"
	"errors"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Execute(ctx context.Context, userID, deviceID, groupID string) (Result, error)
}

// Result is the use-case outcome. NotFound means emit group:notfound
// (success envelope); Fence is set only on a successful member read.
type Result struct {
	Fence    groupmessaging.RosterFence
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

// Execute calls GetGroupFence with session identity. Caller must pass
// non-empty UUIDv7s (handler validates first).
//
// Miss mapping (enumeration-safe → NotFound):
//   - ErrGRPCFailedPrecondition — GROUP_NOT_FOUND (no group_state)
//   - ErrGRPCPermissionDenied — NOT_GROUP_MEMBER
//   - ErrGRPCNotFound — if a peer ever returns NotFound
//
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, userID, deviceID, groupID string) (Result, error) {
	fence, err := s.gms.GetGroupFence(ctx, groupID, userID, deviceID)
	if err != nil {
		if isFenceMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	return Result{Fence: fence}, nil
}

func isFenceMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCPermissionDenied) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
