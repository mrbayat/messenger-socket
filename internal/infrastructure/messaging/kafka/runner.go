package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/IBM/sarama"
	"github.com/matfagroup/otelkit/kafkakit"
	"github.com/matfagroup/otelkit/logkit"
	"golang.org/x/sync/errgroup"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/infrastructure/config"
)

// ConsumerRunner is the lifecycle owner for the Kafka consumer in
// the process. It accepts a slice of port.TopicHandler at
// construction (gathered by DI) and on Run opens ONE
// sarama.ConsumerGroup under the consumer-group id configured via
// KAFKA_CONSUMER_GROUP (config.KafkaConfig.ConsumerGroup). The
// session subscribes to the union of every registered handler's
// Topic() and routes each inbound message to the matching handler
// by topic name.
//
// Run blocks until ctx cancels or the consumer-group hits a fatal
// Sarama error. Shutdown drains in-flight messages via Sarama's own
// session-cleanup path (auto-commit interval bounds offset loss to
// ~1s of in-flight work) and returns when the group has closed.
//
// Adding a new consumer is mechanical: implement port.TopicHandler,
// register it in DI's provideTopicHandlers slice. No change to this
// file. No change to the framework.
type ConsumerRunner struct {
	cfg      config.KafkaConfig
	handlers []port.TopicHandler
}

// NewConsumerRunner wires the runner. handlers is the canonical
// registry — usually built by a DI provider that collects every
// TopicHandler binding. Empty handlers is valid: Run will simply
// block until ctx cancels (the consumer-side of the gateway is
// optional in dev environments).
func NewConsumerRunner(cfg config.KafkaConfig, handlers []port.TopicHandler) *ConsumerRunner {
	return &ConsumerRunner{cfg: cfg, handlers: handlers}
}

// Run is the long-lived entry point invoked from the bootstrap
// goroutine group. ONE sarama.ConsumerGroup is opened under
// r.cfg.ConsumerGroup (KAFKA_CONSUMER_GROUP env), subscribing to
// the union of every registered handler's Topic(). The consume
// loop runs in an errgroup-managed goroutine; an error-drain
// goroutine reads the group's async error channel so it does not
// back-pressure the consumer. Run returns when ctx is cancelled
// (clean) or the group reports a fatal error.
func (r *ConsumerRunner) Run(ctx context.Context) error {
	if len(r.handlers) == 0 {
		<-ctx.Done()
		return nil
	}

	// Single consumer group for every handler — id sourced from
	// config (KAFKA_CONSUMER_GROUP). One session, one Consume
	// invocation subscribing to the union of every handler's topic.
	groupID := r.cfg.ConsumerGroup

	topics := make([]string, 0, len(r.handlers))
	handlersByTopic := make(map[string]port.TopicHandler, len(r.handlers))
	for _, h := range r.handlers {
		topics = append(topics, h.Topic())
		handlersByTopic[h.Topic()] = h
	}

	saramaCfg := buildConfig(r.cfg)
	cg, err := sarama.NewConsumerGroup(r.cfg.Brokers, groupID, saramaCfg)
	if err != nil {
		return fmt.Errorf("kafka runner: new group %s: %w", groupID, err)
	}

	sess := &sessionHandler{byTopic: handlersByTopic, groupID: groupID}

	g, gctx := errgroup.WithContext(ctx)

	// Consume loop: sarama.ConsumerGroup.Consume returns each time
	// a rebalance occurs; we loop until ctx is cancelled or a
	// fatal error escapes the library. Closing the group via
	// defer ensures broker session teardown on every exit path.
	g.Go(func() error {
		defer func() {
			_ = cg.Close()
		}()
		for {
			if err := cg.Consume(gctx, topics, sess); err != nil {
				if errors.Is(err, sarama.ErrClosedConsumerGroup) {
					return nil
				}
				return fmt.Errorf("kafka runner: consume %s: %w", groupID, err)
			}
			if gctx.Err() != nil {
				return nil
			}
		}
	})

	// Drain the group's async error channel. Config.Consumer.Return.Errors
	// is set in buildConfig; without a reader the channel would
	// back-pressure the consumer. For now, write to stderr —
	// TODO(observability) replaces this with the structured logger
	// when the logging phase lands. We do NOT propagate these to
	// the errgroup: rebalance-related errors are transient and
	// killing the whole runner on one of them is too aggressive.
	g.Go(func() error {
		for {
			select {
			case <-gctx.Done():
				return nil
			case err, ok := <-cg.Errors():
				if !ok {
					return nil
				}
				slog.WarnContext(gctx, "kafka runner: consumer group error",
					slog.String("group", groupID),
					slog.String("error", err.Error()),
					logkit.Component("kafka"),
				)
			}
		}
	})

	return g.Wait()
}

// sessionHandler implements sarama.ConsumerGroupHandler. One instance
// is shared by all claims in a single consumer-group session — it is
// stateless beyond the topic→handler routing table.
type sessionHandler struct {
	byTopic map[string]port.TopicHandler
	groupID string
}

// Setup is called at the beginning of a new session, before
// ConsumeClaim. No-op: per-claim state is local to ConsumeClaim.
func (*sessionHandler) Setup(sarama.ConsumerGroupSession) error { return nil }

// Cleanup is called at the end of a session, before the offsets are
// committed. No-op: auto-commit handles offsets and we hold no
// per-session state to release.
func (*sessionHandler) Cleanup(sarama.ConsumerGroupSession) error { return nil }

// ConsumeClaim drives one partition's message stream until the
// session ends. Dispatch strategy: Strategy A — synchronous, in the
// claim loop. The handler's Handle is called inline; the next
// message is not fetched until the previous one returns. This gives
// natural backpressure (a slow handler slows Kafka consumption, no
// internal queue grows), preserves per-partition message order, and
// is the simplest possible code path to debug. Worker-pool dispatch
// (Strategy B) is reserved for a future handler whose measured
// latency would starve a partition — user-contacts-updated does not.
func (s *sessionHandler) ConsumeClaim(sess sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	for {
		select {
		case <-sess.Context().Done():
			return nil
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}
			h, found := s.byTopic[msg.Topic]
			if !found {
				// Topic not registered for this group — should not
				// happen given we subscribe to exactly the handlers'
				// topics, but if it does we mark and move on rather
				// than wedge the partition.
				sess.MarkMessage(msg, "")
				continue
			}
			_ = kafkakit.Consume(msg, s.groupID, func(ctx context.Context) error {
				safeHandle(ctx, h, msg)
				return nil
			})
			// Commit policy: ALWAYS mark, regardless of handler
			// outcome. Auto-commit is on (1s interval, sarama
			// default) so the marked offset lands on the broker
			// within ~1s.
			//
			// TODO(reliability): replace skip-on-error with DLQ +
			// bounded retry once the DLQ infra exists. Today, a
			// poison message is logged and skipped — blocking the
			// partition on it would be worse than skipping until
			// there's somewhere safe to park it.
			sess.MarkMessage(msg, "")
		}
	}
}

// safeHandle wraps the handler call in a recover() so a panic in
// one handler invocation kills exactly one message and never the
// consumer-group session. The recovered panic is logged (stderr for
// now) and the message is treated as a failed delivery — the
// committing/skipping decision is taken by the caller using the
// same policy as for a returned error.
func safeHandle(ctx context.Context, h port.TopicHandler, msg *sarama.ConsumerMessage) {
	defer func() {
		if r := recover(); r != nil {
			slog.ErrorContext(ctx, "kafka runner: handler panic",
				slog.String("topic", msg.Topic),
				slog.Int("partition", int(msg.Partition)),
				slog.Int64("offset", msg.Offset),
				slog.Any("panic", r),
				logkit.Component("kafka"),
			)
		}
	}()
	if err := h.Handle(ctx, msg.Value); err != nil {
		slog.WarnContext(ctx, "kafka runner: handler error",
			slog.String("topic", msg.Topic),
			slog.Int("partition", int(msg.Partition)),
			slog.Int64("offset", msg.Offset),
			slog.String("error", err.Error()),
			logkit.Component("kafka"),
		)
	}
}
