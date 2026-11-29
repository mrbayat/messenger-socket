// Package syncgroups orchestrates the group:sync streaming use case:
// opens one GMS SyncGroups server stream, forwards every batch
// immediately without buffering or coalescing, aggregates per-group
// terminal statuses into group:sync:done, and maps request-level
// failures onto group:sync:error (silently exiting on disconnect).
package syncgroups

import (
	"context"
	"errors"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// Command carries the validated session identity and group cursors for
// one group:sync request.
type Command struct {
	UserID    string
	DeviceID  string
	RequestID string
	Groups    []groupmessaging.SyncGroupCursor
}

// Emitter delivers sync frames to the originating socket.
// EmitBatch / EmitStarted / EmitSenderKeys return found == false when
// the target socket is gone so the use case can abort the upstream
// gRPC stream immediately.
type Emitter interface {
	EmitStarted(ctx context.Context, data groupmessaging.SyncStartedData) (found bool, err error)
	EmitSenderKeys(ctx context.Context, data groupmessaging.SyncSenderKeysData) (found bool, err error)
	EmitBatch(ctx context.Context, data groupmessaging.SyncBatchData) (found bool, err error)
	EmitDone(ctx context.Context, data groupmessaging.SyncDoneData) error
	EmitError(ctx context.Context, data groupmessaging.SyncErrorData) error
}

// UseCase is the interface the Socket.IO handler depends on.
type UseCase interface {
	Execute(ctx context.Context, cmd Command, emit Emitter) error
}

// Service is the canonical implementation.
type Service struct {
	gms port.GroupMessagingClient
}

// NewService wires the use case from the GroupMessagingClient port.
func NewService(gms port.GroupMessagingClient) *Service {
	return &Service{gms: gms}
}

// Execute streams group history from GMS and emits frames to the caller.
func (s *Service) Execute(ctx context.Context, cmd Command, emit Emitter) error {
	if emit == nil {
		return errors.New("syncgroups: emitter is required")
	}

	statuses := make([]groupmessaging.SyncGroupStatus, 0, len(cmd.Groups))

	err := s.gms.SyncGroups(
		ctx,
		groupmessaging.SyncRequest{
			UserID:   cmd.UserID,
			DeviceID: cmd.DeviceID,
			Groups:   cmd.Groups,
		},
		func(batch groupmessaging.SyncBatch) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			found, emitErr := emit.EmitBatch(ctx, groupmessaging.ToSyncBatchData(cmd.RequestID, batch))
			if emitErr != nil {
				return emitErr
			}
			if !found {
				return context.Canceled
			}
			return nil
		},
		func(st groupmessaging.SyncGroupStatus) error {
			statuses = append(statuses, st)
			return nil
		},
		func(started groupmessaging.SyncStarted) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			found, emitErr := emit.EmitStarted(ctx, groupmessaging.ToSyncStartedData(cmd.RequestID, started))
			if emitErr != nil {
				return emitErr
			}
			if !found {
				return context.Canceled
			}
			return nil
		},
		func(keys groupmessaging.SyncSenderKeys) error {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			found, emitErr := emit.EmitSenderKeys(ctx, groupmessaging.ToSyncSenderKeysData(cmd.RequestID, keys))
			if emitErr != nil {
				return emitErr
			}
			if !found {
				return context.Canceled
			}
			return nil
		},
	)
	if err == nil {
		if ctx.Err() != nil {
			return nil
		}
		return emit.EmitDone(ctx, groupmessaging.ToSyncDoneData(cmd.RequestID, statuses))
	}

	// Disconnect-driven cancellation: never emit group:sync:error or group:sync:done.
	if errors.Is(err, context.Canceled) || errors.Is(ctx.Err(), context.Canceled) {
		return nil
	}

	code := mapErrorCode(ctx, err)
	_ = emit.EmitError(ctx, groupmessaging.SyncErrorData{
		RequestID: cmd.RequestID,
		Code:      code,
	})
	return err
}

func mapErrorCode(ctx context.Context, err error) string {
	switch {
	case errors.Is(err, port.ErrGRPCTimeout),
		errors.Is(err, context.DeadlineExceeded),
		errors.Is(ctx.Err(), context.DeadlineExceeded):
		return groupmessaging.SyncErrTimeout
	case errors.Is(err, port.ErrGRPCInvalidArgument):
		return groupmessaging.SyncErrBadRequest
	default:
		return groupmessaging.SyncErrInternalError
	}
}
