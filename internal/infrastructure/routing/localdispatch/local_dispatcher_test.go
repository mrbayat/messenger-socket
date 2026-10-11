package localdispatch

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"socket-gateway-service/internal/domain/event"
)

func recordSpans(t *testing.T) *tracetest.SpanRecorder {
	t.Helper()
	rec := tracetest.NewSpanRecorder()
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))
	t.Cleanup(func() { otel.SetTracerProvider(prev) })
	return rec
}

func spanNames(rec *tracetest.SpanRecorder) []string {
	var names []string
	for _, s := range rec.Ended() {
		names = append(names, s.Name())
	}
	return names
}

func TestDeliveryEventName_UsesSuppliedNameWithoutDecoding(t *testing.T) {
	payload := payload4KiB(t)
	assert.Equal(t, "SUPPLIED", deliveryEventName("SUPPLIED", []byte(`not json`)))
	allocs := testing.AllocsPerRun(100, func() { sinkName = deliveryEventName(benchEvent, payload) })
	assert.Zero(t, allocs, "a supplied name must not decode the payload")
}

func TestDeliveryEventName_EmptyFallsBackToPayload(t *testing.T) {
	assert.Equal(t, benchEvent, deliveryEventName("", payload4KiB(t)))
	assert.Equal(t, event.MessageChannel, deliveryEventName("", []byte(`{"event":`)))
	assert.Equal(t, event.MessageChannel, deliveryEventName("", []byte(`{"status":"success"}`)))
	assert.Equal(t, event.MessageChannel, deliveryEventName("", []byte(`{"event":""}`)))
}

func TestEmitLocal_ClientFrameUnchangedAndSpanNamed(t *testing.T) {
	payload := payload4KiB(t)
	cases := []struct {
		name     string
		supplied string
		payload  []byte
		wantSpan string
	}{
		{"name carried", benchEvent, payload, "ws.send " + benchEvent},
		{"legacy empty name", "", payload, "ws.send " + benchEvent},
		{"legacy malformed payload", "", []byte(`{"event":1}`), "ws.send " + event.MessageChannel},
		{"legacy payload without event", "", []byte(`{"status":"success"}`), "ws.send " + event.MessageChannel},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := recordSpans(t)
			h := newHarness(t)
			c := h.connect(t)
			d := New(h.io)

			found, err := d.EmitLocal(context.Background(), c.sid, tc.supplied, tc.payload)
			require.NoError(t, err)
			require.True(t, found)

			want := `42["` + event.MessageChannel + `",` + string(tc.payload) + `]`
			var got string
			require.True(t, c.await(func(f string) bool {
				if strings.HasPrefix(f, "42") {
					got = f
					return true
				}
				return false
			}), "client never received the frame")
			assert.Equal(t, want, got, "client bytes must not depend on the carried name")
			assert.Equal(t, []string{tc.wantSpan}, spanNames(rec))
		})
	}
}

func TestEmitLocal_UnknownSocketNotFound(t *testing.T) {
	rec := recordSpans(t)
	d := New(newHarness(t).io)
	found, err := d.EmitLocal(context.Background(), "missing", benchEvent, []byte(`{}`))
	require.NoError(t, err)
	assert.False(t, found)
	assert.Empty(t, spanNames(rec), "no delivery span for a socket that is not here")
}
