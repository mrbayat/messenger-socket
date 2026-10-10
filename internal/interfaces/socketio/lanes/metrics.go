package lanes

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Metrics observes lane activity. Implementations must be concurrency-safe
// and cheap; they are called on the admission path.
type Metrics interface {
	QueueDepth(l Lane, depth int)
	Overflow(l Lane)
	DroppedOnDisconnect(l Lane, n int)
	Wait(l Lane, d time.Duration)
	Process(l Lane, d time.Duration)
	Timeout(l Lane)
	Panic(l Lane)
	ActiveWorkers(l Lane, delta int)
	Abandoned(l Lane, delta int)
	AbandonLimit(l Lane, action AbandonLimitAction)
	Paused(l Lane, delta int)
}

// NoopMetrics discards everything.
type NoopMetrics struct{}

func (NoopMetrics) QueueDepth(Lane, int)                  {}
func (NoopMetrics) Overflow(Lane)                         {}
func (NoopMetrics) DroppedOnDisconnect(Lane, int)         {}
func (NoopMetrics) Wait(Lane, time.Duration)              {}
func (NoopMetrics) Process(Lane, time.Duration)           {}
func (NoopMetrics) Timeout(Lane)                          {}
func (NoopMetrics) Panic(Lane)                            {}
func (NoopMetrics) ActiveWorkers(Lane, int)               {}
func (NoopMetrics) Abandoned(Lane, int)                   {}
func (NoopMetrics) AbandonLimit(Lane, AbandonLimitAction) {}
func (NoopMetrics) Paused(Lane, int)                      {}

const metricMeterName = "websocket-gateway/socket-lanes"

// OTelMetrics records lane metrics through the global OpenTelemetry meter.
// Every metric has the lane name as attribute; abandon_limit also has the
// action (reject or close).
type OTelMetrics struct {
	attrs      [numLanes]metric.MeasurementOption
	limitAttrs [numLanes][AbandonClose + 1]metric.MeasurementOption

	queueDepth    metric.Int64Histogram
	overflow      metric.Int64Counter
	dropped       metric.Int64Counter
	wait          metric.Float64Histogram
	process       metric.Float64Histogram
	timeout       metric.Int64Counter
	panics        metric.Int64Counter
	activeWorkers metric.Int64UpDownCounter
	abandoned     metric.Int64UpDownCounter
	abandonLimit  metric.Int64Counter
	paused        metric.Int64UpDownCounter
}

// NewOTelMetrics creates the instruments. A failing instrument is replaced
// by a no-op one, matching the global meter's behaviour.
func NewOTelMetrics() *OTelMetrics {
	meter := otel.Meter(metricMeterName)
	m := &OTelMetrics{}
	for i := range m.attrs {
		m.attrs[i] = metric.WithAttributeSet(attribute.NewSet(attribute.String("lane", Lane(i).String())))
		for a := range m.limitAttrs[i] {
			m.limitAttrs[i][a] = metric.WithAttributeSet(attribute.NewSet(
				attribute.String("lane", Lane(i).String()),
				attribute.String("action", AbandonLimitAction(a).String())))
		}
	}
	m.queueDepth, _ = meter.Int64Histogram("socket_lane.queue_depth",
		metric.WithDescription("Lane queue depth sampled at enqueue and dequeue"),
		metric.WithExplicitBucketBoundaries(0, 1, 2, 4, 8, 16, 32, 64, 128, 256))
	m.overflow, _ = meter.Int64Counter("socket_lane.overflow",
		metric.WithDescription("Events rejected because their lane was full"))
	m.dropped, _ = meter.Int64Counter("socket_lane.dropped_on_disconnect",
		metric.WithDescription("Queued events dropped when the socket disconnected"))
	latency := metric.WithExplicitBucketBoundaries(0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15)
	m.wait, _ = meter.Float64Histogram("socket_lane.wait",
		metric.WithDescription("Time from enqueue to start of processing"), metric.WithUnit("s"), latency)
	m.process, _ = meter.Float64Histogram("socket_lane.process",
		metric.WithDescription("Time from start to end of processing"), metric.WithUnit("s"), latency)
	m.timeout, _ = meter.Int64Counter("socket_lane.timeout",
		metric.WithDescription("Events whose lane stopped waiting after the event timeout"))
	m.panics, _ = meter.Int64Counter("socket_lane.panic",
		metric.WithDescription("Panics recovered by lane workers"))
	m.activeWorkers, _ = meter.Int64UpDownCounter("socket_lane.active_workers",
		metric.WithDescription("Running lane worker goroutines"))
	m.abandoned, _ = meter.Int64UpDownCounter("socket_lane.abandoned_handlers",
		metric.WithDescription("Handlers still running after their lane stopped waiting for them"))
	m.abandonLimit, _ = meter.Int64Counter("socket_lane.abandon_limit",
		metric.WithDescription("Lanes that timed out while their previously abandoned handler was still running; action=reject paused the lane, action=close closed the socket"))
	m.paused, _ = meter.Int64UpDownCounter("socket_lane.paused",
		metric.WithDescription("Lanes currently paused by on_abandon_limit=reject"))
	return m
}

func (m *OTelMetrics) QueueDepth(l Lane, depth int) {
	if m.queueDepth != nil {
		m.queueDepth.Record(context.Background(), int64(depth), m.attrs[l])
	}
}

func (m *OTelMetrics) Overflow(l Lane) {
	if m.overflow != nil {
		m.overflow.Add(context.Background(), 1, m.attrs[l])
	}
}

func (m *OTelMetrics) DroppedOnDisconnect(l Lane, n int) {
	if m.dropped != nil {
		m.dropped.Add(context.Background(), int64(n), m.attrs[l])
	}
}

func (m *OTelMetrics) Wait(l Lane, d time.Duration) {
	if m.wait != nil {
		m.wait.Record(context.Background(), d.Seconds(), m.attrs[l])
	}
}

func (m *OTelMetrics) Process(l Lane, d time.Duration) {
	if m.process != nil {
		m.process.Record(context.Background(), d.Seconds(), m.attrs[l])
	}
}

func (m *OTelMetrics) Timeout(l Lane) {
	if m.timeout != nil {
		m.timeout.Add(context.Background(), 1, m.attrs[l])
	}
}

func (m *OTelMetrics) Panic(l Lane) {
	if m.panics != nil {
		m.panics.Add(context.Background(), 1, m.attrs[l])
	}
}

func (m *OTelMetrics) ActiveWorkers(l Lane, delta int) {
	if m.activeWorkers != nil {
		m.activeWorkers.Add(context.Background(), int64(delta), m.attrs[l])
	}
}

func (m *OTelMetrics) Abandoned(l Lane, delta int) {
	if m.abandoned != nil {
		m.abandoned.Add(context.Background(), int64(delta), m.attrs[l])
	}
}

func (m *OTelMetrics) AbandonLimit(l Lane, action AbandonLimitAction) {
	if m.abandonLimit != nil && action <= AbandonClose {
		m.abandonLimit.Add(context.Background(), 1, m.limitAttrs[l][action])
	}
}

func (m *OTelMetrics) Paused(l Lane, delta int) {
	if m.paused != nil {
		m.paused.Add(context.Background(), int64(delta), m.attrs[l])
	}
}
