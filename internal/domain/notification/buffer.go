package notification

import "context"

// NotificationBuffer batches outbound send-notification Kafka messages
// and flushes them by size or time threshold. Implementations are
// process-local (no cross-instance coordination) and intentionally
// non-durable — crash loss of buffered notifications is acceptable.
type NotificationBuffer interface {
	// Send enqueues one message. May trigger an immediate flush when
	// the in-memory buffer reaches its size threshold.
	// Returns an error if the buffer has been shut down or the input
	// channel is full (backpressure).
	Send(ctx context.Context, userID string, payload []byte) error

	// Start begins the background ticker / select goroutine. Call once
	// after construction.
	Start()

	// Stop stops accepting messages, flushes any remaining buffer, and
	// blocks until done or the configured shutdown timeout elapses.
	Stop() error
}
