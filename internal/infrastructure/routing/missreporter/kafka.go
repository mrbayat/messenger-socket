package missreporter

import (
	"context"
	"encoding/json"
	"time"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/pkg/logger"
)

// publishTimeout bounds a single durable-path publish so a stuck broker
// cannot pin miss-reporting goroutines indefinitely.
const publishTimeout = 5 * time.Second

// KafkaReporter implements port.MissReporter by publishing each
// DeliveryMiss to messaging.TopicMessageDeliveryMiss via a synchronous
// Kafka publisher. ReportMiss itself is non-blocking (detached goroutine)
// and never surfaces errors to the routing caller — on publish failure it
// falls back to LogReporter so the miss is still observable.
type KafkaReporter struct {
	publisher appport.KafkaPublisher
	fallback  port.MissReporter
}

// NewKafkaReporter constructs the durable Kafka MissReporter. publisher
// must be non-nil.
func NewKafkaReporter(publisher appport.KafkaPublisher) *KafkaReporter {
	return &KafkaReporter{
		publisher: publisher,
		fallback:  NewLogReporter(),
	}
}

var _ port.MissReporter = (*KafkaReporter)(nil)

// New selects the production Kafka reporter when a publisher is available;
// otherwise returns LogReporter (tests / local-dev without Kafka).
func New(publisher appport.KafkaPublisher) port.MissReporter {
	if publisher == nil {
		return NewLogReporter()
	}
	return NewKafkaReporter(publisher)
}

// wirePayload is the JSON body published to TopicMessageDeliveryMiss.
// Field names are lowerCamelCase per project convention. Kept as a
// private DTO so the domain DeliveryMiss stays free of JSON tags.
type wirePayload struct {
	MessageID  string    `json:"messageId"`
	UserID     string    `json:"userId"`
	DeviceID   string    `json:"deviceId"`
	Reason     string    `json:"reason"`
	ObservedAt time.Time `json:"observedAt"`
	TraceID    string    `json:"traceId"`
}

// ReportMiss schedules a durable publish and returns immediately.
func (r *KafkaReporter) ReportMiss(ctx context.Context, m routing.DeliveryMiss) {
	// Detach from the caller's deadline so a cancelled request ctx does
	// not cancel the durable hand-off; still honor a bounded timeout.
	go r.publish(m)
}

func (r *KafkaReporter) publish(m routing.DeliveryMiss) {
	ctx, cancel := context.WithTimeout(context.Background(), publishTimeout)
	defer cancel()

	body, err := json.Marshal(wirePayload{
		MessageID:  m.MessageID,
		UserID:     m.UserID.String(),
		DeviceID:   m.DeviceID.String(),
		Reason:     string(m.Reason),
		ObservedAt: m.ObservedAt,
		TraceID:    m.TraceID,
	})
	if err != nil {
		logger.Error("routing miss: marshal DeliveryMiss failed; falling back to log",
			"kind", "routing", "scope", "miss",
			"message_id", m.MessageID, "err", err)
		r.fallback.ReportMiss(ctx, m)
		return
	}

	// Deliberate partition key: userID so Kafka preserves per-user miss
	// ordering for durable-path consumers. messageID is only the fallback
	// when userID is empty (malformed miss) — not an arbitrary default.
	key := m.UserID.String()
	if key == "" {
		key = m.MessageID
	}

	if err := r.publisher.Publish(ctx, messaging.TopicMessageDeliveryMiss, key, body); err != nil {
		logger.Error("routing miss: Kafka publish failed; falling back to log",
			"kind", "routing", "scope", "miss",
			"topic", messaging.TopicMessageDeliveryMiss,
			"message_id", m.MessageID,
			"user_id", m.UserID.String(),
			"err", err)
		r.fallback.ReportMiss(ctx, m)
		return
	}
}
