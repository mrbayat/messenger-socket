package devicesyncclient

import (
	"fmt"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"socket-gateway-service/internal/domain/devicesync"
	grpcinfra "socket-gateway-service/internal/infrastructure/grpc"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
)

const errorInfoDomain = "device-sync-service"

func mapRPCError(err error) error {
	mapped := grpcinfra.MapError(err)
	st, ok := status.FromError(err)
	if !ok {
		return mapped
	}
	var info *errdetails.ErrorInfo
	var violations []*errdetails.BadRequest_FieldViolation
	for _, d := range st.Details() {
		switch v := unpackDetail(d).(type) {
		case *errdetails.ErrorInfo:
			if info == nil {
				info = v
			}
		case *errdetails.BadRequest:
			violations = append(violations, v.GetFieldViolations()...)
		}
	}
	if info != nil && info.GetDomain() == errorInfoDomain {
		if sentinel := devicesync.SentinelFor(devicesync.Reason(info.GetReason())); sentinel != nil {
			return fmt.Errorf("%w: %w", sentinel, mapped)
		}
	}
	if st.Code() == codes.InvalidArgument && len(violations) > 0 {
		return fmt.Errorf("%w: %w", toValidationError(violations), mapped)
	}
	return mapped
}

func unpackDetail(d any) any {
	a, ok := d.(*anypb.Any)
	if !ok {
		return d
	}
	msg, err := a.UnmarshalNew()
	if err != nil {
		return nil
	}
	return msg
}

func toValidationError(in []*errdetails.BadRequest_FieldViolation) *devicesync.ValidationError {
	out := make([]devicesync.FieldViolation, 0, len(in))
	for _, v := range in {
		out = append(out, devicesync.FieldViolation{
			Field:       v.GetField(),
			Description: v.GetDescription(),
		})
	}
	return &devicesync.ValidationError{Violations: out}
}

func fromProtoSession(s *pb.BootstrapSession) devicesync.Session {
	if s == nil {
		return devicesync.Session{}
	}
	return devicesync.Session{
		SessionID:          s.GetSessionId(),
		DeviceID:           s.GetDeviceId(),
		UserID:             s.GetUserId(),
		PrimaryDeviceID:    s.GetPrimaryDeviceId(),
		Status:             s.GetStatus(),
		PrimaryStatus:      s.GetPrimaryStatus(),
		NextBatchIndex:     s.GetNextBatchIndex(),
		ChatsCount:         s.GetChatsCount(),
		TotalBatches:       s.GetTotalBatches(),
		ChatsBatchSize:     s.GetChatsBatchSize(),
		LastDeliveredBatch: s.GetLastDeliveredBatch(),
		CreatedAtMs:        s.GetCreatedAtMs(),
		UpdatedAtMs:        s.GetUpdatedAtMs(),
	}
}

func fromProtoScope(s *pb.BootstrapScope) devicesync.Scope {
	if s == nil {
		return devicesync.Scope{}
	}
	return devicesync.Scope{
		Mode:             s.GetMode(),
		LastMessageCount: s.GetLastMessageCount(),
	}
}

func fromProtoOutcome(o pb.BatchOutcome) devicesync.BatchOutcome {
	switch o {
	case pb.BatchOutcome_BATCH_OUTCOME_APPLIED:
		return devicesync.BatchOutcomeApplied
	case pb.BatchOutcome_BATCH_OUTCOME_DUPLICATE:
		return devicesync.BatchOutcomeDuplicate
	default:
		return devicesync.BatchOutcomeUnspecified
	}
}

func copyBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	out := make([]byte, len(src))
	copy(out, src)
	return out
}
