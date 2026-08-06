package kafka

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matfagroup/otelkit/logkit"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"

	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/notification"
	"socket-gateway-service/internal/infrastructure/config"
)

// Sentinel errors returned by NotificationBuffer.Send.
var (
	ErrNotificationBufferStopped = errors.New("notification buffer: stopped")
	ErrNotificationBufferFull    = errors.New("notification buffer: channel full")
)

const (
	slowFlushThreshold = time.Second
	metricMeterName    = "websocket-gateway/notification-buffer"
)

// batchPublisher is the SyncProducer surface the buffer needs. Kept as
// an interface so unit tests can inject a fake without a live Kafka.
type batchPublisher interface {
	PublishBatch(ctx context.Context, msgs []BatchMessage) error
}

// bufferedNotification is one enqueued send-notification payload.
type bufferedNotification struct {
	userID  string
	payload []byte
}

// NotificationBuffer collects send-notification messages and flushes
// them to Kafka via SyncProducer.PublishBatch (sarama SendMessages).
//
// Thread-safety: a single owner goroutine owns the in-memory slice and
// listens on a select over the input channel, a ticker, and stop.
// Callers never touch the slice; they only non-blockingly send on msgs.
type NotificationBuffer struct {
	publisher batchPublisher
	cfg       config.NotificationBufferConfig

	msgs   chan bufferedNotification
	stopCh chan struct{}
	doneCh chan struct{}

	accepting atomic.Bool
	startOnce sync.Once
	stopOnce  sync.Once

	messagesBuffered metric.Int64Counter
	flushesTotal     metric.Int64Counter
}

var _ notification.NotificationBuffer = (*NotificationBuffer)(nil)

// NewNotificationBuffer constructs a stopped buffer. Call Start after
// wiring; Stop is integrated into the gateway shutdown path.
func NewNotificationBuffer(publisher *SyncProducer, cfg config.NotificationBufferConfig) *NotificationBuffer {
	return newNotificationBuffer(publisher, cfg)
}

func newNotificationBuffer(publisher batchPublisher, cfg config.NotificationBufferConfig) *NotificationBuffer {
	// Cap the input channel at 2× size so brief spikes absorb while
	// a flush is in flight; beyond that Send returns ErrNotificationBufferFull.
	chanCap := cfg.Size * 2
	if chanCap < 1 {
		chanCap = 1
	}

	b := &NotificationBuffer{
		publisher: publisher,
		cfg:       cfg,
		msgs:      make(chan bufferedNotification, chanCap),
		stopCh:    make(chan struct{}),
		doneCh:    make(chan struct{}),
	}
	b.accepting.Store(true)
	b.initMetrics()
	return b
}

func (b *NotificationBuffer) initMetrics() {
	meter := otel.Meter(metricMeterName)
	if c, err := meter.Int64Counter(
		"notification_buffer.messages_buffered",
		metric.WithDescription("Total notification messages accepted into the buffer"),
	); err == nil {
		b.messagesBuffered = c
	}
	if c, err := meter.Int64Counter(
		"notification_buffer.flushes",
		metric.WithDescription("Total notification buffer flushes performed"),
	); err == nil {
		b.flushesTotal = c
	}
}

// Start launches the owner goroutine. Idempotent.
func (b *NotificationBuffer) Start() {
	b.startOnce.Do(func() {
		go b.loop()
		slog.Info("notification buffer started",
			slog.Int("size", b.cfg.Size),
			slog.Int("flush_interval_ms", b.cfg.FlushIntervalMs),
			slog.Int("shutdown_timeout_sec", b.cfg.ShutdownTimeoutSec),
			logkit.Component("notification-buffer"),
		)
	})
}

// Send enqueues a message. Non-blocking: a full channel returns
// ErrNotificationBufferFull so the caller can surface backpressure.
func (b *NotificationBuffer) Send(ctx context.Context, userID string, payload []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !b.accepting.Load() {
		return ErrNotificationBufferStopped
	}
	msg := bufferedNotification{userID: userID, payload: payload}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.stopCh:
		return ErrNotificationBufferStopped
	case b.msgs <- msg:
		if b.messagesBuffered != nil {
			b.messagesBuffered.Add(ctx, 1)
		}
		return nil
	default:
		return ErrNotificationBufferFull
	}
}

// Stop stops accepting, signals the owner goroutine to flush and exit,
// and waits up to ShutdownTimeout. Idempotent.
func (b *NotificationBuffer) Stop() error {
	var stopErr error
	b.stopOnce.Do(func() {
		b.accepting.Store(false)
		close(b.stopCh)

		timer := time.NewTimer(b.cfg.ShutdownTimeout())
		defer timer.Stop()

		select {
		case <-b.doneCh:
			slog.Info("notification buffer stopped",
				logkit.Component("notification-buffer"),
			)
		case <-timer.C:
			slog.Warn("notification buffer shutdown timed out; remaining messages may be dropped",
				slog.Int("shutdown_timeout_sec", b.cfg.ShutdownTimeoutSec),
				logkit.Component("notification-buffer"),
			)
			stopErr = errors.New("notification buffer: shutdown timed out")
		}
	})
	return stopErr
}

func (b *NotificationBuffer) loop() {
	defer close(b.doneCh)

	ticker := time.NewTicker(b.cfg.FlushInterval())
	defer ticker.Stop()

	buf := make([]bufferedNotification, 0, b.cfg.Size)

	flush := func() {
		if len(buf) == 0 {
			return
		}
		batch := buf
		buf = make([]bufferedNotification, 0, b.cfg.Size)
		b.flush(batch)
	}

	for {
		select {
		case msg := <-b.msgs:
			buf = append(buf, msg)
			if len(buf) >= b.cfg.Size {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-b.stopCh:
			// Drain anything still sitting in the channel, then final flush.
			for {
				select {
				case msg := <-b.msgs:
					buf = append(buf, msg)
					if len(buf) >= b.cfg.Size {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

func (b *NotificationBuffer) flush(batch []bufferedNotification) {
	if len(batch) == 0 {
		return
	}

	msgs := make([]BatchMessage, len(batch))
	for i, m := range batch {
		msgs[i] = BatchMessage{
			Topic:       messaging.TopicSendNotification,
			AggregateID: m.userID,
			Payload:     m.payload,
		}
	}

	start := time.Now()
	err := b.publisher.PublishBatch(context.Background(), msgs)
	elapsed := time.Since(start)

	if b.flushesTotal != nil {
		b.flushesTotal.Add(context.Background(), 1)
	}

	if err != nil {
		slog.Warn("notification buffer flush failed",
			slog.Int("count", len(batch)),
			slog.String("error", err.Error()),
			slog.Duration("elapsed", elapsed),
			logkit.Component("notification-buffer"),
		)
		return
	}

	slog.Info("notification buffer flush",
		slog.Int("count", len(batch)),
		slog.Duration("elapsed", elapsed),
		logkit.Component("notification-buffer"),
	)
	if elapsed > slowFlushThreshold {
		slog.Warn("notification buffer slow flush",
			slog.Int("count", len(batch)),
			slog.Duration("elapsed", elapsed),
			logkit.Component("notification-buffer"),
		)
	}
}
