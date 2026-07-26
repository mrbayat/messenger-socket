package nats

import (
	"context"
	"fmt"

	natsc "github.com/nats-io/nats.go"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/infrastructure/config"
	"socket-gateway-service/pkg/logger"
)

// ConsumerRunner is the lifecycle owner for inbound NATS subject
// handlers. It accepts a slice of port.SubjectHandler at construction
// (gathered by DI) and on Run opens one QueueSubscribe per handler
// under the shared queue group from NATS_CONSUMER_QUEUE_GROUP.
//
// Run blocks until ctx cancels. Shutdown unsubscribes every active
// subscription; connection drain remains the Client.Close path.
//
// Adding a new consumer is mechanical: implement port.SubjectHandler,
// register it in DI's provideSubjectHandlers slice. No change to this
// file.
type ConsumerRunner struct {
	client   *Client
	queue    string
	handlers []port.SubjectHandler
}

// NewConsumerRunner wires the runner. Empty handlers is valid: Run
// blocks until ctx cancels (NATS consume side is optional when no
// subject handlers are registered).
func NewConsumerRunner(client *Client, cfg config.NATSConfig, handlers []port.SubjectHandler) *ConsumerRunner {
	return &ConsumerRunner{
		client:   client,
		queue:    cfg.ConsumerQueueGroup,
		handlers: handlers,
	}
}

// Run opens queue subscriptions for every registered handler and
// blocks until ctx is cancelled. Handler invocations are synchronous
// on the nats.go callback goroutine (natural backpressure; mirrors
// Kafka ConsumerRunner Strategy A).
func (r *ConsumerRunner) Run(ctx context.Context) error {
	if len(r.handlers) == 0 {
		<-ctx.Done()
		return nil
	}

	subs := make([]*natsc.Subscription, 0, len(r.handlers))
	for _, h := range r.handlers {
		handler := h
		subject := handler.Subject()
		sub, err := r.client.QueueSubscribe(subject, r.queue, func(msg *natsc.Msg) {
			safeHandle(ctx, handler, msg)
		})
		if err != nil {
			for _, s := range subs {
				_ = s.Unsubscribe()
			}
			return fmt.Errorf("nats runner: subscribe %s: %w", subject, err)
		}
		subs = append(subs, sub)
		logger.Info("nats runner: subscribed",
			"subject", subject,
			"queue", r.queue,
		)
	}

	<-ctx.Done()

	for _, sub := range subs {
		if err := sub.Unsubscribe(); err != nil {
			logger.Warn("nats runner: unsubscribe failed",
				"subject", sub.Subject,
				"err", err,
			)
		}
	}
	return nil
}

// safeHandle wraps the handler call in a recover() so a panic in one
// invocation never tears down the NATS connection callbacks. Errors
// are logged and skipped — same commit-and-skip spirit as the Kafka
// runner (presence / advisory traffic; DLQ deferred).
func safeHandle(ctx context.Context, h port.SubjectHandler, msg *natsc.Msg) {
	subject := ""
	if msg != nil {
		subject = msg.Subject
	}
	defer func() {
		if rec := recover(); rec != nil {
			logger.Error("nats runner: handler panic",
				"subject", subject,
				"panic", rec,
			)
		}
	}()
	if msg == nil {
		return
	}
	if err := h.Handle(ctx, msg.Data); err != nil {
		logger.Warn("nats runner: handler error",
			"subject", subject,
			"err", err,
		)
	}
}
