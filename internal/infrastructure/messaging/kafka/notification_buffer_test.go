package kafka

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/infrastructure/config"
)

type fakeBatchPublisher struct {
	mu       sync.Mutex
	batches  [][]BatchMessage
	err      error
	calls    atomic.Int32
	lastSize atomic.Int32
}

func (f *fakeBatchPublisher) PublishBatch(_ context.Context, msgs []BatchMessage) error {
	f.calls.Add(1)
	f.lastSize.Store(int32(len(msgs)))
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]BatchMessage, len(msgs))
	copy(cp, msgs)
	f.batches = append(f.batches, cp)
	return f.err
}

func (f *fakeBatchPublisher) totalMessages() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, b := range f.batches {
		n += len(b)
	}
	return n
}

func testBufferConfig(size, flushMs, shutdownSec int) config.NotificationBufferConfig {
	return config.NotificationBufferConfig{
		Size:               size,
		FlushIntervalMs:    flushMs,
		ShutdownTimeoutSec: shutdownSec,
	}
}

func TestNotificationBuffer_FlushOnSize(t *testing.T) {
	pub := &fakeBatchPublisher{}
	b := newNotificationBuffer(pub, testBufferConfig(3, 10_000, 2))
	b.Start()
	t.Cleanup(func() { _ = b.Stop() })

	ctx := context.Background()
	for i := 0; i < 3; i++ {
		require.NoError(t, b.Send(ctx, "user-1", []byte(`{"n":1}`)))
	}

	require.Eventually(t, func() bool {
		return pub.calls.Load() >= 1 && pub.lastSize.Load() == 3 && pub.totalMessages() == 3
	}, time.Second, 10*time.Millisecond)

	pub.mu.Lock()
	first := pub.batches[0][0]
	pub.mu.Unlock()
	require.Equal(t, messaging.TopicSendNotification, first.Topic)
	require.Equal(t, "user-1", first.AggregateID)
}

func TestNotificationBuffer_FlushOnTicker(t *testing.T) {
	pub := &fakeBatchPublisher{}
	b := newNotificationBuffer(pub, testBufferConfig(100, 30, 2))
	b.Start()
	t.Cleanup(func() { _ = b.Stop() })

	require.NoError(t, b.Send(context.Background(), "user-2", []byte(`payload`)))

	require.Eventually(t, func() bool {
		return pub.totalMessages() == 1
	}, time.Second, 10*time.Millisecond)
}

func TestNotificationBuffer_SendBackpressure(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	pub := &blockingBatchPublisher{started: started, release: release}
	// size=1 → channel cap=2; hold the first flush open while filling the channel.
	b := newNotificationBuffer(pub, testBufferConfig(1, 10_000, 2))
	b.Start()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		_ = b.Stop()
	})

	ctx := context.Background()
	require.NoError(t, b.Send(ctx, "u", []byte("a")))
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("flush did not start")
	}

	require.NoError(t, b.Send(ctx, "u", []byte("b")))
	require.NoError(t, b.Send(ctx, "u", []byte("c")))
	err := b.Send(ctx, "u", []byte("d"))
	require.ErrorIs(t, err, ErrNotificationBufferFull)
}

type blockingBatchPublisher struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (f *blockingBatchPublisher) PublishBatch(_ context.Context, _ []BatchMessage) error {
	f.once.Do(func() { close(f.started) })
	<-f.release
	return nil
}

func TestNotificationBuffer_SendAfterStop(t *testing.T) {
	pub := &fakeBatchPublisher{}
	b := newNotificationBuffer(pub, testBufferConfig(10, 10_000, 2))
	b.Start()
	require.NoError(t, b.Stop())

	err := b.Send(context.Background(), "u", []byte("x"))
	require.ErrorIs(t, err, ErrNotificationBufferStopped)
}

func TestNotificationBuffer_StopFinalFlush(t *testing.T) {
	pub := &fakeBatchPublisher{}
	b := newNotificationBuffer(pub, testBufferConfig(100, 10_000, 2))
	b.Start()

	require.NoError(t, b.Send(context.Background(), "u", []byte("final")))
	require.NoError(t, b.Stop())

	require.Equal(t, 1, pub.totalMessages())
}

func TestNotificationBuffer_FlushErrorLoggedNotRetried(t *testing.T) {
	pub := &fakeBatchPublisher{err: errors.New("broker down")}
	b := newNotificationBuffer(pub, testBufferConfig(2, 10_000, 2))
	b.Start()
	t.Cleanup(func() { _ = b.Stop() })

	ctx := context.Background()
	require.NoError(t, b.Send(ctx, "u", []byte("1")))
	require.NoError(t, b.Send(ctx, "u", []byte("2")))

	require.Eventually(t, func() bool {
		return pub.calls.Load() == 1
	}, time.Second, 10*time.Millisecond)

	// No retry: still exactly one PublishBatch call.
	time.Sleep(50 * time.Millisecond)
	require.Equal(t, int32(1), pub.calls.Load())
}

func TestNotificationBuffer_EmptyFlushIsNoop(t *testing.T) {
	pub := &fakeBatchPublisher{}
	b := newNotificationBuffer(pub, testBufferConfig(10, 20, 2))
	b.Start()
	time.Sleep(60 * time.Millisecond)
	require.NoError(t, b.Stop())
	require.Equal(t, int32(0), pub.calls.Load())
}
