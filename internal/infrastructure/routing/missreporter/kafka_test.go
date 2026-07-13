package missreporter

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
)

type fakePublisher struct {
	mu       sync.Mutex
	calls    []publishCall
	err      error
	blockFor time.Duration // optional stall to exercise async return
}

type publishCall struct {
	topic       string
	aggregateID string
	payload     []byte
}

func (f *fakePublisher) Publish(_ context.Context, topic, aggregateID string, payload []byte) error {
	if f.blockFor > 0 {
		time.Sleep(f.blockFor)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := make([]byte, len(payload))
	copy(cp, payload)
	f.calls = append(f.calls, publishCall{topic: topic, aggregateID: aggregateID, payload: cp})
	return f.err
}

func (f *fakePublisher) waitCalls(t *testing.T, n int) []publishCall {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		f.mu.Lock()
		if len(f.calls) >= n {
			out := append([]publishCall(nil), f.calls...)
			f.mu.Unlock()
			return out
		}
		f.mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	t.Fatalf("timed out waiting for %d publish calls; got %d", n, len(f.calls))
	return nil
}

func TestKafkaReporter_PublishesDeliveryMiss(t *testing.T) {
	pub := &fakePublisher{}
	r := NewKafkaReporter(pub)

	miss := routing.DeliveryMiss{
		MessageID:  "msg-1",
		UserID:     routing.UserID("user-1"),
		DeviceID:   routing.DeviceID("device-1"),
		Reason:     routing.MissSocketGone,
		ObservedAt: time.Date(2026, 7, 13, 12, 0, 0, 0, time.UTC),
		TraceID:    "trace-1",
	}

	r.ReportMiss(context.Background(), miss)

	calls := pub.waitCalls(t, 1)
	c := calls[0]
	if c.topic != messaging.TopicMessageDeliveryMiss {
		t.Fatalf("topic=%q, want %q", c.topic, messaging.TopicMessageDeliveryMiss)
	}
	if c.aggregateID != "user-1" {
		t.Fatalf("aggregateID=%q, want user-1 (partition key)", c.aggregateID)
	}

	var got wirePayload
	if err := json.Unmarshal(c.payload, &got); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if got.MessageID != "msg-1" || got.UserID != "user-1" || got.DeviceID != "device-1" {
		t.Fatalf("payload ids=%+v", got)
	}
	if got.Reason != string(routing.MissSocketGone) {
		t.Fatalf("reason=%q", got.Reason)
	}
	if got.TraceID != "trace-1" {
		t.Fatalf("traceId=%q", got.TraceID)
	}
	if !got.ObservedAt.Equal(miss.ObservedAt) {
		t.Fatalf("observedAt=%v, want %v", got.ObservedAt, miss.ObservedAt)
	}
}

func TestKafkaReporter_ReportMissReturnsBeforePublishCompletes(t *testing.T) {
	pub := &fakePublisher{blockFor: 50 * time.Millisecond}
	r := NewKafkaReporter(pub)

	start := time.Now()
	r.ReportMiss(context.Background(), routing.DeliveryMiss{
		MessageID: "msg-async",
		UserID:    routing.UserID("u"),
		Reason:    routing.MissNoConnection,
	})
	if elapsed := time.Since(start); elapsed > 20*time.Millisecond {
		t.Fatalf("ReportMiss blocked for %v; must return immediately", elapsed)
	}
	_ = pub.waitCalls(t, 1)
}

func TestKafkaReporter_EmptyUserIDFallsBackToMessageIDKey(t *testing.T) {
	pub := &fakePublisher{}
	r := NewKafkaReporter(pub)

	r.ReportMiss(context.Background(), routing.DeliveryMiss{
		MessageID: "msg-only",
		Reason:    routing.MissNoConnection,
	})
	calls := pub.waitCalls(t, 1)
	if calls[0].aggregateID != "msg-only" {
		t.Fatalf("aggregateID=%q, want messageId when userId empty", calls[0].aggregateID)
	}
}

func TestNew_NilPublisherUsesLogReporter(t *testing.T) {
	got := New(nil)
	if _, ok := got.(*LogReporter); !ok {
		t.Fatalf("New(nil) type=%T, want *LogReporter", got)
	}
}

func TestNew_WithPublisherUsesKafkaReporter(t *testing.T) {
	got := New(&fakePublisher{})
	if _, ok := got.(*KafkaReporter); !ok {
		t.Fatalf("New(publisher) type=%T, want *KafkaReporter", got)
	}
}
