// Package registergroupdevice orchestrates the group:devices:register
// Socket.IO write: GroupMessagingClient.RegisterGroupDevice with
// session userID + deviceID. Membership is GMS-enforced.
// Enumeration-safe misses (unknown group / non-member) collapse to
// NotFound on the wire. Web-only gating lives in the handler.
package registergroupdevice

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
// (success envelope); Fence is set only on a successful upsert.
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

// Execute calls RegisterGroupDevice with session identity. Caller must
// pass non-empty UUIDv7s (handler validates first) and enforce web-only.
//
// Miss mapping (enumeration-safe → NotFound):
//   - ErrGRPCFailedPrecondition — GROUP_NOT_FOUND (no group_state)
//   - ErrGRPCPermissionDenied — NOT_GROUP_MEMBER
//   - ErrGRPCNotFound — if a peer ever returns NotFound
//
// FenceMismatchError must not happen on register (no epoch/hash sent);
// if it appears, it propagates for INTERNAL_SERVER_ERROR.
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, userID, deviceID, groupID string) (Result, error) {
	fence, err := s.gms.RegisterGroupDevice(ctx, groupmessaging.RegisterDeviceRequest{
		GroupID:  groupID,
		UserID:   userID,
		DeviceID: deviceID,
	})
	if err != nil {
		if isRegisterMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	return Result{Fence: fence}, nil
}

func isRegisterMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCPermissionDenied) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
