package lanes

import (
	"context"
	"math/rand/v2"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// deadlockTimeout fails a test that would otherwise hang.
const deadlockTimeout = 5 * time.Second

func waitClosed(t *testing.T, ch <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(deadlockTimeout):
		t.Fatalf("timed out waiting for %s", what)
	}
}

func eventually(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(deadlockTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

func openSet(t *testing.T, cfg Config, m Metrics) *Set {
	t.Helper()
	s := NewSet(context.Background(), cfg, Options{ID: "test", Metrics: m})
	s.Open()
	t.Cleanup(s.Close)
	return s
}

// blocker enqueues an event that signals started and then blocks until
// release is closed.
func blocker(t *testing.T, s *Set, l Lane) (started, release chan struct{}) {
	t.Helper()
	started, release = make(chan struct{}), make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(l, Event{Name: "blocker", Run: func(context.Context) {
		close(started)
		<-release
	}}))
	waitClosed(t, started, "blocker to start")
	return started, release
}

func TestTable_UnmappedEventsUseDefault(t *testing.T) {
	tbl := Table{"DIRECT_MESSAGE_SEND": Chat, "app:state": Presence}
	require.Equal(t, Chat, tbl.LaneFor("DIRECT_MESSAGE_SEND"))
	require.Equal(t, Presence, tbl.LaneFor("app:state"))
	require.Equal(t, Default, tbl.LaneFor("SOMETHING_ELSE"))
}

func TestConfig_Capacity(t *testing.T) {
	require.Equal(t, DefaultQueueCapacity, Config{}.CapacityFor(Chat))
	cfg := Config{QueueCapacity: 10, CapacityOverrides: map[Lane]int{Default: 256}}
	require.Equal(t, 10, cfg.CapacityFor(Chat))
	require.Equal(t, 256, cfg.CapacityFor(Default))
}

func TestFIFO_RandomHandlerLatency(t *testing.T) {
	const n = 1000
	s := openSet(t, Config{QueueCapacity: n}, nil)

	var mu sync.Mutex
	got := make([]int, 0, n)
	done := make(chan struct{})
	for i := range n {
		var sleep time.Duration
		if rand.IntN(4) == 0 {
			sleep = time.Duration(rand.IntN(100)) * time.Microsecond
		}
		require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) {
			time.Sleep(sleep)
			mu.Lock()
			got = append(got, i)
			mu.Unlock()
			if i == n-1 {
				close(done)
			}
		}}))
		// Let the worker drain and exit now and then, so FIFO is also
		// checked across worker restarts.
		if rand.IntN(50) == 0 {
			time.Sleep(time.Duration(rand.IntN(200)) * time.Microsecond)
		}
	}
	waitClosed(t, done, "last event")

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, got, n)
	for i, v := range got {
		require.Equal(t, i, v, "event %d ran at position %d", v, i)
	}
}

func TestLanesRunConcurrently(t *testing.T) {
	s := openSet(t, Config{}, nil)
	_, release := blocker(t, s, Chat)

	chat2 := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(chat2) }}))

	for _, l := range []Lane{Presence, Call, Default} {
		ran := make(chan struct{})
		require.Equal(t, Accepted, s.Enqueue(l, Event{Run: func(context.Context) { close(ran) }}))
		waitClosed(t, ran, l.String()+" event while chat is blocked")
	}

	select {
	case <-chat2:
		t.Fatal("second chat event overtook the blocked one")
	default:
	}
	close(release)
	waitClosed(t, chat2, "second chat event")
}

func TestSocketsDoNotSerializeEachOther(t *testing.T) {
	a := openSet(t, Config{}, nil)
	b := openSet(t, Config{}, nil)
	_, release := blocker(t, a, Chat)
	defer close(release)

	ran := make(chan struct{})
	require.Equal(t, Accepted, b.Enqueue(Chat, Event{Run: func(context.Context) { close(ran) }}))
	waitClosed(t, ran, "other socket's chat event")
}

func TestOverflow_RejectsWithoutBlockingOrSpawning(t *testing.T) {
	m := &RecordingMetrics{}
	s := openSet(t, Config{QueueCapacity: 4}, m)
	_, release := blocker(t, s, Chat)
	defer close(release)

	for range 4 {
		require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) {}}))
	}

	var rejected []Result
	before := runtime.NumGoroutine()
	start := time.Now()
	res := s.Enqueue(Chat, Event{
		Run:    func(context.Context) { t.Error("overflowed event ran") },
		Reject: func(r Result) { rejected = append(rejected, r) },
	})
	elapsed := time.Since(start)
	after := runtime.NumGoroutine()

	require.Equal(t, Overflow, res)
	require.Equal(t, []Result{Overflow}, rejected)
	require.EqualValues(t, 1, m.Overflows.Load())
	require.LessOrEqual(t, after, before, "overflow must not start goroutines")
	require.Less(t, elapsed, 50*time.Millisecond, "overflow must not block")

	ran := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Presence, Event{Run: func(context.Context) { close(ran) }}))
	waitClosed(t, ran, "presence event while chat is full")
}

func TestTimeout_ReleasesLane(t *testing.T) {
	m := &RecordingMetrics{}
	s := openSet(t, Config{EventTimeout: 50 * time.Millisecond}, m)

	stuck := make(chan struct{})
	ctxErr := make(chan error, 1)
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(ctx context.Context) {
		<-ctx.Done()
		ctxErr <- ctx.Err()
		<-stuck
	}}))
	next := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(next) }}))

	waitClosed(t, next, "event after the stuck one")
	require.ErrorIs(t, <-ctxErr, context.DeadlineExceeded)
	require.EqualValues(t, 1, m.Timeouts.Load())
	require.EqualValues(t, 1, m.AbandonedNow.Load())

	close(stuck)
	eventually(t, func() bool { return m.AbandonedNow.Load() == 0 }, "abandoned handler to finish")
	eventually(t, func() bool { return m.Workers.Load() == 0 }, "workers to exit")
}

func TestPanic_RecoveredAndLaneContinues(t *testing.T) {
	m := &RecordingMetrics{}
	s := openSet(t, Config{}, m)

	onPanic := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{
		Name:    "boom",
		Run:     func(context.Context) { panic("boom") },
		OnPanic: func() { close(onPanic) },
	}))
	next := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(next) }}))

	waitClosed(t, onPanic, "OnPanic")
	waitClosed(t, next, "event after the panic")
	require.EqualValues(t, 1, m.Panics.Load())
}

func TestClose_DropsQueuedCancelsInFlightAndIsIdempotent(t *testing.T) {
	m := &RecordingMetrics{}
	s := openSet(t, Config{QueueCapacity: 8}, m)

	started, cancelled := make(chan struct{}), make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(ctx context.Context) {
		close(started)
		<-ctx.Done()
		close(cancelled)
	}}))
	waitClosed(t, started, "in-flight event")

	var ran atomic.Int32
	for range 3 {
		require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { ran.Add(1) }}))
	}

	closed := make(chan struct{})
	go func() {
		s.Close()
		close(closed)
	}()
	waitClosed(t, closed, "Close to return")
	waitClosed(t, cancelled, "in-flight ctx cancellation")
	s.Close()

	var rejected []Result
	require.Equal(t, Closed, s.Enqueue(Chat, Event{
		Run:    func(context.Context) { ran.Add(1) },
		Reject: func(r Result) { rejected = append(rejected, r) },
	}))
	require.Equal(t, []Result{Closed}, rejected)

	eventually(t, func() bool { return m.Workers.Load() == 0 }, "workers to exit")
	require.Zero(t, ran.Load(), "queued events must not run after Close")
	require.EqualValues(t, 3, m.Dropped.Load())
	require.ErrorIs(t, s.Context().Err(), context.Canceled)
}

func TestIdleSocketHoldsNoGoroutines(t *testing.T) {
	base := runtime.NumGoroutine()
	m := &RecordingMetrics{}
	s := NewSet(context.Background(), Config{}, Options{Metrics: m})
	s.Open()
	defer s.Close()

	var wg sync.WaitGroup
	for _, l := range All() {
		for range 50 {
			wg.Add(1)
			require.Equal(t, Accepted, s.Enqueue(l, Event{Run: func(context.Context) { wg.Done() }}))
		}
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	waitClosed(t, done, "all events")

	eventually(t, func() bool { return m.Workers.Load() == 0 }, "workers to exit")
	eventually(t, func() bool { return runtime.NumGoroutine() <= base }, "goroutines back to baseline")
	require.LessOrEqual(t, m.PeakWorkers.Load(), int64(len(All())), "at most one worker per lane")
}

func TestNoLostWakeup_EnqueueRacesWorkerExit(t *testing.T) {
	s := openSet(t, Config{}, nil)
	for i := range 10000 {
		done := make(chan struct{})
		require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(done) }}))
		select {
		case <-done:
		case <-time.After(deadlockTimeout):
			t.Fatalf("event %d stranded", i)
		}
	}
}

func TestNoLostWakeup_ConcurrentProducers(t *testing.T) {
	const producers, perProducer = 8, 2000
	m := &RecordingMetrics{}
	s := openSet(t, Config{QueueCapacity: producers * perProducer}, m)

	var ran atomic.Int64
	var wg sync.WaitGroup
	for range producers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range perProducer {
				if s.Enqueue(Chat, Event{Run: func(context.Context) { ran.Add(1) }}) != Accepted {
					t.Error("unexpected rejection")
				}
				if rand.IntN(100) == 0 {
					runtime.Gosched()
				}
			}
		}()
	}
	wg.Wait()
	eventually(t, func() bool { return ran.Load() == producers*perProducer }, "every event to run")
	require.LessOrEqual(t, m.PeakWorkers.Load(), int64(1), "a lane never has two workers")
}

func TestGatedUntilOpen(t *testing.T) {
	s := NewSet(context.Background(), Config{}, Options{})
	defer s.Close()

	ran := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(ran) }}))
	select {
	case <-ran:
		t.Fatal("event ran before Open")
	case <-time.After(20 * time.Millisecond):
	}
	s.Open()
	waitClosed(t, ran, "event after Open")
}

func TestCloseWhileGated_DropsEverything(t *testing.T) {
	m := &RecordingMetrics{}
	s := NewSet(context.Background(), Config{}, Options{Metrics: m})
	for range 3 {
		require.Equal(t, Accepted, s.Enqueue(Call, Event{Run: func(context.Context) { t.Error("ran after Close") }}))
	}
	s.Close()
	s.Open()
	require.EqualValues(t, 3, m.Dropped.Load())
	require.Zero(t, m.PeakWorkers.Load())
}

func TestOverflowLimit_FiresOnceAfterConsecutiveOverflows(t *testing.T) {
	limit := make(chan struct{}, 2)
	s := NewSet(context.Background(), Config{QueueCapacity: 1, OverflowDisconnectAfter: 3}, Options{
		OnOverflowLimit: func() { limit <- struct{}{} },
	})
	s.Open()
	defer s.Close()
	_, release := blocker(t, s, Chat)
	defer close(release)
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) {}}))

	for range 2 {
		require.Equal(t, Overflow, s.Enqueue(Chat, Event{Run: func(context.Context) {}}))
	}
	select {
	case <-limit:
		t.Fatal("limit fired before the threshold")
	case <-time.After(20 * time.Millisecond):
	}
	for range 3 {
		require.Equal(t, Overflow, s.Enqueue(Chat, Event{Run: func(context.Context) {}}))
	}
	select {
	case <-limit:
	case <-time.After(deadlockTimeout):
		t.Fatal("limit did not fire")
	}
	select {
	case <-limit:
		t.Fatal("limit fired twice")
	case <-time.After(20 * time.Millisecond):
	}
}

// A downstream that is always slower than the event timeout must not pile
// up abandoned handlers: each lane holds at most one abandoned event, and
// the next timeout closes the socket.
func TestAbandonLimit_StuckDownstreamKeepsGoroutinesBounded(t *testing.T) {
	const sockets = 200
	base := runtime.NumGoroutine()
	m := &RecordingMetrics{}
	var limits atomic.Int64
	release := make(chan struct{})
	stuck := Event{Name: "stuck", Run: func(context.Context) { <-release }}

	sets := make([]*Set, sockets)
	for i := range sets {
		sets[i] = NewSet(context.Background(), Config{EventTimeout: 20 * time.Millisecond}, Options{
			Metrics:        m,
			OnAbandonLimit: func() { limits.Add(1) },
		})
		sets[i].Open()
		defer sets[i].Close()
	}

	var peak int
	flood := time.Now().Add(300 * time.Millisecond) // 15 timeouts per lane without a cap
	for time.Now().Before(flood) {
		for _, s := range sets {
			for _, l := range All() {
				s.Enqueue(l, stuck)
			}
		}
		peak = max(peak, runtime.NumGoroutine())
		time.Sleep(time.Millisecond)
	}
	eventually(t, func() bool { return limits.Load() == sockets }, "every socket to hit the abandon limit")
	peak = max(peak, runtime.NumGoroutine())

	// Without the cap every lane would hold ~15 stuck handlers by now
	// (sockets*4*15 = 12000 goroutines). With it, at most 2 per lane stay
	// running; the momentary peak may add one short-lived timeout callback
	// per stuck handler and one OnAbandonLimit call per socket.
	maxStuck := sockets * len(All()) * 2
	require.LessOrEqual(t, m.PeakAbandoned.Load(), int64(maxStuck))
	require.LessOrEqual(t, peak-base, 2*maxStuck+sockets, "peak goroutines stay bounded")
	eventually(t, func() bool { return runtime.NumGoroutine()-base <= maxStuck },
		"only the stuck handlers remain")
	require.EqualValues(t, sockets, m.AbandonLimits.Load(), "one abandon-limit close per socket")
	for _, s := range sets {
		require.Equal(t, Closed, s.Enqueue(Chat, stuck), "socket closed by the abandon limit")
	}

	close(release)
	eventually(t, func() bool { return m.AbandonedNow.Load() == 0 }, "abandoned handlers to finish")
	eventually(t, func() bool { return runtime.NumGoroutine() <= base }, "goroutines back to baseline")
}

func TestAbandonLimit_OnlyWhilePreviousAbandonedStillRuns(t *testing.T) {
	m := &RecordingMetrics{}
	var limits atomic.Int64
	s := NewSet(context.Background(), Config{EventTimeout: 20 * time.Millisecond}, Options{
		Metrics:        m,
		OnAbandonLimit: func() { limits.Add(1) },
	})
	s.Open()
	defer s.Close()

	slow := func() (Event, chan struct{}) {
		release := make(chan struct{})
		return Event{Run: func(context.Context) { <-release }}, release
	}

	first, releaseFirst := slow()
	require.Equal(t, Accepted, s.Enqueue(Chat, first))
	eventually(t, func() bool { return m.Timeouts.Load() == 1 }, "first timeout")
	close(releaseFirst)
	eventually(t, func() bool { return m.AbandonedNow.Load() == 0 }, "first abandoned handler to finish")

	second, releaseSecond := slow()
	require.Equal(t, Accepted, s.Enqueue(Chat, second))
	eventually(t, func() bool { return m.Timeouts.Load() == 2 }, "second timeout")
	done := make(chan struct{})
	require.Equal(t, Accepted, s.Enqueue(Chat, Event{Run: func(context.Context) { close(done) }}),
		"a timeout after the previous abandoned handler finished keeps the socket open")
	waitClosed(t, done, "event after the second timeout")
	require.Zero(t, limits.Load())

	third, releaseThird := slow()
	defer close(releaseThird)
	require.Equal(t, Accepted, s.Enqueue(Chat, third))
	eventually(t, func() bool { return limits.Load() == 1 }, "abandon limit while the second is still running")
	require.EqualValues(t, 1, m.AbandonLimits.Load())
	require.Equal(t, Closed, s.Enqueue(Chat, Event{Run: func(context.Context) {}}))
	close(releaseSecond)
}
