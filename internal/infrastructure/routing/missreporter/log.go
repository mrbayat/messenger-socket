// Package missreporter implements port.MissReporter adapters for the
// directed-routing miss hand-off.
//
//   - KafkaReporter (primary): publishes each DeliveryMiss to
//     messaging.TopicMessageDeliveryMiss for the durable/offline path.
//   - LogReporter (fallback / dev): structured warn log only — used when
//     no Kafka publisher is available, and as KafkaReporter's fallback
//     when a publish fails so misses are never silently dropped.
package missreporter

import (
	"context"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/pkg/logger"
)

// LogReporter implements port.MissReporter by emitting a structured
// warn log for every miss. Best-effort and non-blocking (never returns
// an error to the caller — the port contract forbids it). Kept as the
// explicit fallback/dev adapter; production wiring uses KafkaReporter.
type LogReporter struct{}

// NewLogReporter constructs the log-backed MissReporter (fallback/dev).
func NewLogReporter() *LogReporter { return &LogReporter{} }

var _ port.MissReporter = (*LogReporter)(nil)

// ReportMiss logs the miss with reason / messageId / recipient identity.
func (*LogReporter) ReportMiss(_ context.Context, m routing.DeliveryMiss) {
	logger.Warn("routing delivery miss",
		"kind", "routing",
		"scope", "miss",
		"reason", string(m.Reason),
		"message_id", m.MessageID,
		"user_id", m.UserID.String(),
		"device_id", m.DeviceID.String(),
		"trace_id", m.TraceID,
		"observed_at", m.ObservedAt,
	)
}
