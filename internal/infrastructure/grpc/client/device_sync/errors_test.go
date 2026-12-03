package devicesyncclient

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/protoadapt"
	"google.golang.org/protobuf/types/known/anypb"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/devicesync"
	pb "socket-gateway-service/internal/infrastructure/grpc/gen/device_sync/v1"
)

func rpcErr(t *testing.T, code codes.Code, msg string, details ...protoadapt.MessageV1) error {
	t.Helper()
	st, err := status.New(code, msg).WithDetails(details...)
	require.NoError(t, err)
	return st.Err()
}

func errorInfo(domain, reason string) *errdetails.ErrorInfo {
	return &errdetails.ErrorInfo{Domain: domain, Reason: reason}
}

func TestMapRPCError_AllReasons(t *testing.T) {
	cases := []struct {
		reason   string
		code     codes.Code
		sentinel error
		generic  error
	}{
		{"ADMIN_NOT_ALLOWED", codes.PermissionDenied, devicesync.ErrAdminNotAllowed, port.ErrGRPCPermissionDenied},
		{"BOOTSTRAP_NOT_ALLOWED", codes.PermissionDenied, devicesync.ErrBootstrapNotAllowed, port.ErrGRPCPermissionDenied},
		{"PRIMARY_DEVICE_OFFLINE", codes.FailedPrecondition, devicesync.ErrPrimaryDeviceOffline, port.ErrGRPCFailedPrecondition},
		{"SESSION_NOT_FOUND", codes.NotFound, devicesync.ErrSessionNotFound, port.ErrGRPCNotFound},
		{"SESSION_MISMATCH", codes.FailedPrecondition, devicesync.ErrSessionMismatch, port.ErrGRPCFailedPrecondition},
		{"NOT_PRIMARY_DEVICE", codes.PermissionDenied, devicesync.ErrNotPrimaryDevice, port.ErrGRPCPermissionDenied},
		{"SESSION_NOT_IN_PROGRESS", codes.FailedPrecondition, devicesync.ErrSessionNotInProgress, port.ErrGRPCFailedPrecondition},
		{"BATCH_SIZE_EXCEEDED", codes.InvalidArgument, devicesync.ErrBatchSizeExceeded, port.ErrGRPCInvalidArgument},
		{"BATCH_OUT_OF_ORDER", codes.FailedPrecondition, devicesync.ErrBatchOutOfOrder, port.ErrGRPCFailedPrecondition},
		{"BATCH_NOT_FOUND", codes.NotFound, devicesync.ErrBatchNotFound, port.ErrGRPCNotFound},
		{"PAYLOAD_TOO_LARGE", codes.InvalidArgument, devicesync.ErrPayloadTooLarge, port.ErrGRPCInvalidArgument},
	}
	for _, tc := range cases {
		t.Run(tc.reason, func(t *testing.T) {
			err := mapRPCError(rpcErr(t, tc.code, "server detail", errorInfo("device-sync-service", tc.reason)))
			assert.ErrorIs(t, err, tc.sentinel)
			assert.ErrorIs(t, err, tc.generic)
			var verr *devicesync.ValidationError
			assert.False(t, errors.As(err, &verr))
		})
	}
}

func TestMapRPCError_ReasonSentinelsAreDistinct(t *testing.T) {
	err := mapRPCError(rpcErr(t, codes.NotFound, "x", errorInfo("device-sync-service", "SESSION_NOT_FOUND")))
	assert.NotErrorIs(t, err, devicesync.ErrBatchNotFound)
}

func TestMapRPCError_UnknownReasonOrWrongDomainOnlyGeneric(t *testing.T) {
	cases := map[string]*errdetails.ErrorInfo{
		"unknown reason": errorInfo("device-sync-service", "SOMETHING_NEW"),
		"wrong domain":   errorInfo("other-service", "SESSION_NOT_FOUND"),
		"empty":          errorInfo("", ""),
	}
	for name, info := range cases {
		t.Run(name, func(t *testing.T) {
			err := mapRPCError(rpcErr(t, codes.NotFound, "x", info))
			assert.ErrorIs(t, err, port.ErrGRPCNotFound)
			assert.NotErrorIs(t, err, devicesync.ErrSessionNotFound)
		})
	}
}

func TestMapRPCError_ErrorInfoAsAnyIsDecoded(t *testing.T) {
	packed, err := anypb.New(errorInfo("device-sync-service", "NOT_PRIMARY_DEVICE"))
	require.NoError(t, err)
	got := mapRPCError(rpcErr(t, codes.PermissionDenied, "x", packed))
	assert.ErrorIs(t, got, devicesync.ErrNotPrimaryDevice)
	assert.ErrorIs(t, got, port.ErrGRPCPermissionDenied)
}

func TestMapRPCError_ValidationPreservesViolationOrder(t *testing.T) {
	br := &errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{
		{Field: "z_last", Description: "must be set"},
		{Field: "a_first", Description: "too long"},
		{Field: "m_mid", Description: "negative"},
	}}
	err := mapRPCError(rpcErr(t, codes.InvalidArgument, "bad", br))
	var verr *devicesync.ValidationError
	require.True(t, errors.As(err, &verr))
	assert.Equal(t, []devicesync.FieldViolation{
		{Field: "z_last", Description: "must be set"},
		{Field: "a_first", Description: "too long"},
		{Field: "m_mid", Description: "negative"},
	}, verr.Violations)
	assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)
}

func TestMapRPCError_InvalidArgumentWithoutDetailsIsGenericOnly(t *testing.T) {
	err := mapRPCError(status.Error(codes.InvalidArgument, "bad"))
	assert.ErrorIs(t, err, port.ErrGRPCInvalidArgument)
	var verr *devicesync.ValidationError
	assert.False(t, errors.As(err, &verr))
}

func TestMapRPCError_BadRequestIgnoredOutsideInvalidArgument(t *testing.T) {
	br := &errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "f"}}}
	err := mapRPCError(rpcErr(t, codes.FailedPrecondition, "x", br))
	var verr *devicesync.ValidationError
	assert.False(t, errors.As(err, &verr))
	assert.ErrorIs(t, err, port.ErrGRPCFailedPrecondition)
}

func TestMapRPCError_GenericCodes(t *testing.T) {
	cases := []struct {
		code codes.Code
		want error
	}{
		{codes.Unavailable, port.ErrGRPCUnavailable},
		{codes.DeadlineExceeded, port.ErrGRPCTimeout},
		{codes.Unauthenticated, port.ErrGRPCUnauthenticated},
		{codes.Internal, port.ErrGRPCInternal},
	}
	for _, tc := range cases {
		t.Run(tc.code.String(), func(t *testing.T) {
			err := mapRPCError(status.Error(tc.code, "boom"))
			assert.ErrorIs(t, err, tc.want)
		})
	}
}

func TestMapRPCError_NonStatusErrors(t *testing.T) {
	assert.ErrorIs(t, mapRPCError(context.Canceled), context.Canceled)
	assert.ErrorIs(t, mapRPCError(context.DeadlineExceeded), port.ErrGRPCTimeout)
}

func TestClient_PropagatesMappedErrors(t *testing.T) {
	c := newClient(&fakeStub{getSessionInfo: func(context.Context, *pb.GetSessionInfoRequest) (*pb.GetSessionInfoResponse, error) {
		return nil, rpcErr(t, codes.NotFound, "x", errorInfo("device-sync-service", "SESSION_NOT_FOUND"))
	}})
	_, err := c.GetSessionInfo(context.Background(), devicesync.GetSessionInfoRequest{
		DeviceID: "d", CallerUserID: "u", CallerDeviceID: "c",
	})
	assert.ErrorIs(t, err, devicesync.ErrSessionNotFound)
	assert.ErrorIs(t, err, port.ErrGRPCNotFound)
}
