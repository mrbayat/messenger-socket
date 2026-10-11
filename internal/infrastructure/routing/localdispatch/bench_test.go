package localdispatch

import (
	"context"
	"strconv"
	"testing"

	"socket-gateway-service/internal/domain/routing"
)

var sinkName string

// BenchmarkEventNamePerSocket isolates the event-name step EmitLocal runs
// once per target socket, with the name carried in the envelope.
func BenchmarkEventNamePerSocket(b *testing.B) {
	benchEventNamePerSocket(b, benchEvent)
}

// BenchmarkEventNamePerSocketFallback is the same step for an envelope
// without a name (legacy sender): the payload is decoded.
func BenchmarkEventNamePerSocketFallback(b *testing.B) {
	benchEventNamePerSocket(b, "")
}

func benchEventNamePerSocket(b *testing.B, name string) {
	payload := payload4KiB(b)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		sinkName = deliveryEventName(name, payload)
	}
}

// BenchmarkEventNameFanout is the event-name cost of delivering one
// message to n local sockets, without any socket I/O.
func BenchmarkEventNameFanout(b *testing.B) {
	benchEventNameFanout(b, benchEvent)
}

// BenchmarkEventNameFanoutFallback is BenchmarkEventNameFanout for an
// envelope without a name.
func BenchmarkEventNameFanoutFallback(b *testing.B) {
	benchEventNameFanout(b, "")
}

func benchEventNameFanout(b *testing.B, name string) {
	payload := payload4KiB(b)
	for _, n := range []int{1, 10, 100} {
		b.Run("targets="+strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := 0; j < n; j++ {
					sinkName = deliveryEventName(name, payload)
				}
			}
		})
	}
}

// BenchmarkEmitLocalFanout runs the real EmitLocal against n connected
// sockets. It includes the Socket.IO encode and websocket write, which
// this change does not touch.
func BenchmarkEmitLocalFanout(b *testing.B) {
	benchEmitLocalFanout(b, benchEvent)
}

// BenchmarkEmitLocalFanoutFallback is BenchmarkEmitLocalFanout for an
// envelope without a name.
func BenchmarkEmitLocalFanoutFallback(b *testing.B) {
	benchEmitLocalFanout(b, "")
}

func benchEmitLocalFanout(b *testing.B, name string) {
	payload := payload4KiB(b)
	for _, n := range []int{1, 10, 100} {
		b.Run("targets="+strconv.Itoa(n), func(b *testing.B) {
			h := newHarness(b)
			sids := make([]routing.SocketID, n)
			for j := range sids {
				sids[j] = h.connect(b).sid
			}
			d := New(h.io)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for _, sid := range sids {
					if found, err := d.EmitLocal(ctx, sid, name, payload); !found || err != nil {
						b.Fatalf("emit: found=%v err=%v", found, err)
					}
				}
			}
		})
	}
}
