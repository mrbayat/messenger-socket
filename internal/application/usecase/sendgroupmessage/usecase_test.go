package sendgroupmessage_test

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/usecase/sendgroupmessage"
	"socket-gateway-service/internal/domain/groupmessaging"
)

type stubGMS struct {
	port.GroupMessagingClient
	resp groupmessaging.SendResponse
	err  error
}

func (s *stubGMS) SendGroupMessage(context.Context, groupmessaging.SendRequest) (groupmessaging.SendResponse, error) {
	return s.resp, s.err
}

func TestExecute_ErrorMapping(t *testing.T) {
	t.Run("PermissionDenied maps to AccessDenied", func(t *testing.T) {
		res, err := sendgroupmessage.NewService(&stubGMS{err: port.ErrGRPCPermissionDenied}).Execute(context.Background(), sendgroupmessage.Command{})
		require.NoError(t, err)
		assert.True(t, res.AccessDenied)
		assert.False(t, res.NotFound)
		assert.Nil(t, res.Mismatch)
	})

	t.Run("NotFound maps to NotFound", func(t *testing.T) {
		res, err := sendgroupmessage.NewService(&stubGMS{err: fmt.Errorf("%w: %w", groupmessaging.ErrGroupNotFound, port.ErrGRPCNotFound)}).Execute(context.Background(), sendgroupmessage.Command{})
		require.NoError(t, err)
		assert.True(t, res.NotFound)
		assert.False(t, res.AccessDenied)
	})

	t.Run("FailedPrecondition maps to NotFound", func(t *testing.T) {
		res, err := sendgroupmessage.NewService(&stubGMS{err: port.ErrGRPCFailedPrecondition}).Execute(context.Background(), sendgroupmessage.Command{})
		require.NoError(t, err)
		assert.True(t, res.NotFound)
		assert.False(t, res.AccessDenied)
	})

	t.Run("FenceMismatchError maps to Mismatch", func(t *testing.T) {
		fence := groupmessaging.RosterFence{CurrentEpoch: 4, UserIDs: []string{"u1"}}
		res, err := sendgroupmessage.NewService(&stubGMS{err: &groupmessaging.FenceMismatchError{Fence: fence}}).Execute(context.Background(), sendgroupmessage.Command{})
		require.NoError(t, err)
		require.NotNil(t, res.Mismatch)
		assert.Equal(t, int32(4), res.Mismatch.CurrentEpoch)
		assert.False(t, res.AccessDenied)
		assert.False(t, res.NotFound)
	})

	t.Run("Internal error propagates", func(t *testing.T) {
		want := errors.New("boom")
		_, err := sendgroupmessage.NewService(&stubGMS{err: want}).Execute(context.Background(), sendgroupmessage.Command{})
		assert.ErrorIs(t, err, want)
	})
}
