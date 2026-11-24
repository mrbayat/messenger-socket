package interceptor

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type stubClientStream struct {
	grpc.ClientStream
}

func TestStreamAPIKey_InjectsHeader(t *testing.T) {
	ic := StreamAPIKey("super-secret-key")
	wantStream := &stubClientStream{}

	var gotMD metadata.MD
	var gotOK bool
	streamer := func(
		ctx context.Context,
		_ *grpc.StreamDesc,
		_ *grpc.ClientConn,
		_ string,
		_ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		gotMD, gotOK = metadata.FromOutgoingContext(ctx)
		return wantStream, nil
	}

	stream, err := ic(context.Background(), &grpc.StreamDesc{}, nil, "/groupmessaging.v1.GroupMessaging/SyncGroups", streamer)
	require.NoError(t, err)
	assert.Same(t, wantStream, stream)
	require.True(t, gotOK)
	assert.Equal(t, []string{"super-secret-key"}, gotMD.Get("x-api-key"))
}

func TestStreamAPIKey_EmptyKeyIsPassthrough(t *testing.T) {
	ic := StreamAPIKey("")
	wantErr := errors.New("dial failed")

	var gotOK bool
	streamer := func(
		ctx context.Context,
		_ *grpc.StreamDesc,
		_ *grpc.ClientConn,
		_ string,
		_ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		_, gotOK = metadata.FromOutgoingContext(ctx)
		return nil, wantErr
	}

	stream, err := ic(context.Background(), &grpc.StreamDesc{}, nil, "/groupmessaging.v1.GroupMessaging/SyncGroups", streamer)
	assert.Nil(t, stream)
	assert.ErrorIs(t, err, wantErr)
	assert.False(t, gotOK, "empty key must not attach outgoing metadata")
}

func TestStreamMetadata_FixedDropsEmptyAndCombinesExtras(t *testing.T) {
	extras := func(_ context.Context, method string) []string {
		return []string{
			"x-method", method,
			"x-empty-val", "",
			"", "orphan-val",
			"x-req-id", "req-123",
		}
	}
	ic := StreamMetadata([]string{
		"x-api-key", "k1",
		"x-blank", "",
		"", "ignored",
	}, extras)

	var gotMD metadata.MD
	streamer := func(
		ctx context.Context,
		_ *grpc.StreamDesc,
		_ *grpc.ClientConn,
		_ string,
		_ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		gotMD, _ = metadata.FromOutgoingContext(ctx)
		return &stubClientStream{}, nil
	}

	const m = "/groupmessaging.v1.GroupMessaging/SyncGroups"
	ctx := metadata.AppendToOutgoingContext(context.Background(), "x-existing", "keep")
	_, err := ic(ctx, &grpc.StreamDesc{}, nil, m, streamer)
	require.NoError(t, err)

	assert.Equal(t, []string{"keep"}, gotMD.Get("x-existing"))
	assert.Equal(t, []string{"k1"}, gotMD.Get("x-api-key"))
	assert.Equal(t, []string{m}, gotMD.Get("x-method"))
	assert.Equal(t, []string{"req-123"}, gotMD.Get("x-req-id"))
	assert.Empty(t, gotMD.Get("x-blank"))
	assert.Empty(t, gotMD.Get("x-empty-val"))
}

func TestStreamMetadata_ConcurrentSafeWithExtras(t *testing.T) {
	ic := StreamMetadata(
		[]string{"x-api-key", "k1", "x-drop", ""},
		func(_ context.Context, method string) []string {
			return []string{"x-method", method}
		},
	)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(m string) {
			defer wg.Done()
			streamer := func(
				ctx context.Context,
				_ *grpc.StreamDesc,
				_ *grpc.ClientConn,
				_ string,
				_ ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				md, ok := metadata.FromOutgoingContext(ctx)
				if !ok || len(md.Get("x-api-key")) != 1 || len(md.Get("x-method")) != 1 {
					return nil, errors.New("unexpected metadata")
				}
				return &stubClientStream{}, nil
			}
			_, err := ic(context.Background(), &grpc.StreamDesc{}, nil, m, streamer)
			assert.NoError(t, err)
		}("/svc/Method")
	}
	wg.Wait()
}
