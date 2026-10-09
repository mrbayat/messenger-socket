package lanes

import (
	"sync"
	"sync/atomic"
	"time"
)

// RecordingMetrics keeps every observation in memory. Meant for tests and
// benchmarks, not production.
type RecordingMetrics struct {
	Overflows     atomic.Int64
	Dropped       atomic.Int64
	Timeouts      atomic.Int64
	Panics        atomic.Int64
	Workers       atomic.Int64
	PeakWorkers   atomic.Int64
	AbandonedNow  atomic.Int64
	PeakAbandoned atomic.Int64
	AbandonedAll  atomic.Int64
	AbandonLimits atomic.Int64
	// AbandonRejects counts the AbandonLimits with AbandonReject.
	AbandonRejects atomic.Int64
	MaxQueueDepth  atomic.Int64
	PausedNow      atomic.Int64
	PeakPaused     atomic.Int64

	mu    sync.Mutex
	waits []time.Duration
	procs []time.Duration
}

func (r *RecordingMetrics) QueueDepth(_ Lane, depth int) {
	for {
		cur := r.MaxQueueDepth.Load()
		if int64(depth) <= cur || r.MaxQueueDepth.CompareAndSwap(cur, int64(depth)) {
			return
		}
	}
}

func (r *RecordingMetrics) Overflow(Lane)                     { r.Overflows.Add(1) }
func (r *RecordingMetrics) DroppedOnDisconnect(_ Lane, n int) { r.Dropped.Add(int64(n)) }
func (r *RecordingMetrics) Timeout(Lane)                      { r.Timeouts.Add(1) }
func (r *RecordingMetrics) Panic(Lane)                        { r.Panics.Add(1) }

func (r *RecordingMetrics) AbandonLimit(_ Lane, action AbandonLimitAction) {
	r.AbandonLimits.Add(1)
	if action == AbandonReject {
		r.AbandonRejects.Add(1)
	}
}

func (r *RecordingMetrics) Paused(_ Lane, delta int) {
	n := r.PausedNow.Add(int64(delta))
	for {
		cur := r.PeakPaused.Load()
		if n <= cur || r.PeakPaused.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (r *RecordingMetrics) Abandoned(_ Lane, delta int) {
	n := r.AbandonedNow.Add(int64(delta))
	if delta > 0 {
		r.AbandonedAll.Add(int64(delta))
	}
	for {
		cur := r.PeakAbandoned.Load()
		if n <= cur || r.PeakAbandoned.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (r *RecordingMetrics) ActiveWorkers(_ Lane, delta int) {
	n := r.Workers.Add(int64(delta))
	for {
		cur := r.PeakWorkers.Load()
		if n <= cur || r.PeakWorkers.CompareAndSwap(cur, n) {
			return
		}
	}
}

func (r *RecordingMetrics) Wait(_ Lane, d time.Duration) {
	r.mu.Lock()
	r.waits = append(r.waits, d)
	r.mu.Unlock()
}

func (r *RecordingMetrics) Process(_ Lane, d time.Duration) {
	r.mu.Lock()
	r.procs = append(r.procs, d)
	r.mu.Unlock()
}

// Samples returns copies of the recorded wait and process durations.
func (r *RecordingMetrics) Samples() (waits, process []time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]time.Duration(nil), r.waits...), append([]time.Duration(nil), r.procs...)
}
