// Package getgroupdevices orchestrates the group:devices:get Socket.IO
// read: GroupMessagingClient.GetGroupDevices with session userID.
// Membership is GMS-enforced. Enumeration-safe misses (unknown group /
// non-member) collapse to NotFound on the wire. Empty device list is
// success, not a miss. Not web-gated.
package getgroupdevices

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
// (success envelope). Devices/DeviceHash are set only on success;
// Devices is never nil.
type Result struct {
	Devices                []groupmessaging.GroupDevice
	ParticipantWebRevision string
	NotFound               bool
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessaging client.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute calls GetGroupDevices with session identity. Caller must pass
// non-empty UUIDv7s (handler validates first).
//
// Miss mapping (enumeration-safe → NotFound):
//   - ErrGRPCFailedPrecondition — GROUP_NOT_FOUND (no group_state)
//   - ErrGRPCPermissionDenied — NOT_GROUP_MEMBER
//   - ErrGRPCNotFound — if a peer ever returns NotFound
//
// InvalidArgument propagates for BAD_REQUEST; other errs → INTERNAL.
func (s *Service) Execute(ctx context.Context, userID, deviceID, groupID string) (Result, error) {
	resp, err := s.gms.GetGroupDevices(ctx, groupID, userID, deviceID)
	if err != nil {
		if isDevicesMiss(err) {
			return Result{NotFound: true}, nil
		}
		return Result{}, err
	}
	devices := resp.Devices
	if devices == nil {
		devices = []groupmessaging.GroupDevice{}
	}
	return Result{Devices: devices, ParticipantWebRevision: resp.CurrentParticipantWebRevision}, nil
}

func isDevicesMiss(err error) bool {
	return errors.Is(err, port.ErrGRPCFailedPrecondition) ||
		errors.Is(err, port.ErrGRPCPermissionDenied) ||
		errors.Is(err, port.ErrGRPCNotFound)
}
