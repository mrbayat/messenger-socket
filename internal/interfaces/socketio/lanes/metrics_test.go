package lanes

import (
	"testing"
	"time"
)

func TestOTelMetrics_InstrumentsCreatedAndRecordingIsSafe(t *testing.T) {
	m := NewOTelMetrics()
	if m.queueDepth == nil || m.overflow == nil || m.dropped == nil || m.wait == nil || m.process == nil ||
		m.timeout == nil || m.panics == nil || m.activeWorkers == nil || m.abandoned == nil || m.abandonLimit == nil || m.paused == nil {
		t.Fatalf("missing instrument: %+v", m)
	}
	for _, l := range All() {
		m.QueueDepth(l, 3)
		m.Overflow(l)
		m.DroppedOnDisconnect(l, 2)
		m.Wait(l, time.Millisecond)
		m.Process(l, time.Millisecond)
		m.Timeout(l)
		m.Panic(l)
		m.ActiveWorkers(l, 1)
		m.ActiveWorkers(l, -1)
		m.Abandoned(l, 1)
		m.Abandoned(l, -1)
		m.AbandonLimit(l, AbandonReject)
		m.AbandonLimit(l, AbandonClose)
		m.Paused(l, 1)
		m.Paused(l, -1)
	}
}
