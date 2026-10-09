package handler

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
)

// These tests drive the real server (see panicguard_test.go) with ordered
// lanes enabled, and compare client-visible behaviour with lanes disabled.

func useLanes(t *testing.T, table lanes.Table, cfg lanes.Config) *lanes.RecordingMetrics {
	t.Helper()
	m := &lanes.RecordingMetrics{}
	harnessLanes = &Lanes{Table: table, Config: cfg, Metrics: m}
	t.Cleanup(func() { harnessLanes = nil })
	return m
}

// bothModes runs fn with lanes disabled and enabled.
func bothModes(t *testing.T, table lanes.Table, fn func(t *testing.T)) {
	t.Run("lanes_off", fn)
	t.Run("lanes_on", func(t *testing.T) {
		useLanes(t, table, lanes.Config{})
		fn(t)
	})
}

func TestPanicGuardSuite_WithLanes(t *testing.T) {
	suite := map[string]func(*testing.T){
		"UnwrappedHandlerPanic":    TestPanicInUnwrappedHandler_OnlyThatSocketGetsInternalError,
		"WrappedHandlerPanic":      TestPanicInWrappedHandler_SingleInternalError,
		"HandlerErrorContract":     TestHandlerErrors_KeepTheirContract,
		"SuccessfulHandler":        TestSuccessfulHandler_Unchanged,
		"AuthMiddlewarePanic":      TestPanicInAuthMiddleware_EventBlockedSocketSurvives,
		"RateLimitMiddlewarePanic": TestPanicInRateLimitMiddleware_IsRecovered,
		"OnAnyPanic":               TestPanicInOnAny_LoggedAndSocketSurvives,
		"ConnectionCallbackPanic":  TestPanicInConnectionCallback_DropsOnlyThatSocket,
	}
	for name, fn := range suite {
		t.Run(name, func(t *testing.T) {
			useLanes(t, lanes.Table{}, lanes.Config{})
			fn(t)
		})
	}
}

// recorder collects one string per handled event.
type recorder struct {
	mu  sync.Mutex
	got []string
}

func (r *recorder) add(s string) {
	r.mu.Lock()
	r.got = append(r.got, s)
	r.mu.Unlock()
}

func (r *recorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.got...)
}

func payloadField(args []any, key string) string {
	if len(args) == 0 {
		return ""
	}
	m, _ := args[0].(map[string]any)
	return fmt.Sprint(m[key])
}

func jitter(max time.Duration) { time.Sleep(rand.N(max)) }

func TestLanes_DirectMessageSendArrivesInOrder(t *testing.T) {
	const n = 300
	useLanes(t, lanes.Table{event.DirectMessageSend: lanes.Chat}, lanes.Config{QueueCapacity: 512})
	rec := &recorder{}
	h := newHarness(t, listener(event.DirectMessageSend, func(_ *socket.Socket, args []any) {
		jitter(2 * time.Millisecond)
		rec.add(payloadField(args, "n"))
	}))
	c := h.connect(t)

	for i := 0; i < n; i++ {
		c.write(fmt.Sprintf(`42["%s",{"n":%d}]`, event.DirectMessageSend, i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == n }, 10*time.Second, 10*time.Millisecond)

	want := make([]string, n)
	for i := range want {
		want[i] = fmt.Sprint(i)
	}
	assert.Equal(t, want, rec.snapshot())
}

func TestLanes_AppStateFinalStateIsLastSent(t *testing.T) {
	const n = 100
	useLanes(t, lanes.Table{event.AppState: lanes.Presence}, lanes.Config{QueueCapacity: 256})
	rec := &recorder{}
	h := newHarness(t, listener(event.AppState, func(_ *socket.Socket, args []any) {
		jitter(time.Millisecond)
		rec.add(payloadField(args, "state"))
	}))
	c := h.connect(t)

	states := []string{"foreground", "background"}
	var last string
	for i := 0; i < n; i++ {
		last = states[rand.N(len(states))]
		c.write(fmt.Sprintf(`42["%s",{"state":"%s","i":%d}]`, event.AppState, last, i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == n }, 10*time.Second, 10*time.Millisecond)
	got := rec.snapshot()
	assert.Equal(t, last, got[len(got)-1])
}

func TestLanes_CallStartThenLeavedStayOrdered(t *testing.T) {
	useLanes(t, lanes.Table{event.CallStart: lanes.Call, event.CallLeaved: lanes.Call}, lanes.Config{})
	rec := &recorder{}
	h := newHarness(t,
		listener(event.CallStart, func(_ *socket.Socket, args []any) {
			time.Sleep(10 * time.Millisecond) // slower than leave: unordered dispatch would flip them
			rec.add("start:" + payloadField(args, "call"))
		}),
		listener(event.CallLeaved, func(_ *socket.Socket, args []any) {
			rec.add("leaved:" + payloadField(args, "call"))
		}),
	)
	c := h.connect(t)

	const calls = 20
	var want []string
	for i := 0; i < calls; i++ {
		c.write(fmt.Sprintf(`42["%s",{"call":%d}]`, event.CallStart, i))
		c.write(fmt.Sprintf(`42["%s",{"call":%d}]`, event.CallLeaved, i))
		want = append(want, fmt.Sprintf("start:%d", i), fmt.Sprintf("leaved:%d", i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 2*calls }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, want, rec.snapshot())
}

func TestLanes_IndependentLanesDoNotBlockEachOther(t *testing.T) {
	useLanes(t, lanes.Table{"slow": lanes.Chat, "ok": lanes.Presence}, lanes.Config{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	h := newHarness(t, listener("slow", func(*socket.Socket, []any) { <-release }))
	c := h.connect(t)

	c.emit("slow")
	c.ping() // presence lane answers while the chat lane is busy
}

// collect returns every frame up to and including the first matching one.
func (c *client) collect(what string, match func(string) bool) []string {
	c.t.Helper()
	deadline := time.After(testWait)
	var seen []string
	for {
		select {
		case f, ok := <-c.frames:
			if !ok {
				c.t.Fatalf("connection closed while waiting for %s; seen %q", what, seen)
			}
			seen = append(seen, f)
			if match(f) {
				return seen
			}
		case <-deadline:
			c.t.Fatalf("timed out waiting for %s; seen %q", what, seen)
		}
	}
}

func TestLanes_OverflowAnswersOverloadedAck(t *testing.T) {
	m := useLanes(t, lanes.Table{"slow": lanes.Chat}, lanes.Config{CapacityOverrides: map[lanes.Lane]int{lanes.Chat: 1}})
	release := make(chan struct{})
	h := newHarness(t, listener("slow", func(*socket.Socket, []any) { <-release }))
	c := h.connect(t)

	c.write(`42["slow",{}]`) // running
	require.Eventually(t, func() bool { return m.Workers.Load() >= 1 }, testWait, time.Millisecond)
	c.write(`42["slow",{}]`)  // queued (capacity 1)
	c.write(`421["slow",{}]`) // overflow
	ack := c.expect("overload ack", func(f string) bool { return strings.HasPrefix(f, "431") })
	assert.Equal(t, `431[{"error":"overloaded","retry_after":1}]`, ack)
	assert.Equal(t, int64(1), m.Overflows.Load())

	close(release)
	c.ping() // socket stays connected
}

func TestLanes_RateLimitRejectionUnchanged(t *testing.T) {
	var frames [2][]string
	i := 0
	bothModes(t, lanes.Table{"limited": lanes.Chat}, func(t *testing.T) {
		rec := &recorder{}
		h := newHarness(t, listener("limited", func(*socket.Socket, []any) { rec.add("ran") }))
		c := h.connect(t)

		c.write(`427["limited",{}]`)
		frames[i] = c.collect("rate-limit ack", func(f string) bool { return strings.HasPrefix(f, "437") })
		i++
		c.ping()
		assert.Empty(t, rec.snapshot(), "rate-limited event must not run")
	})
	assert.Equal(t, []string{
		`42["rate_limit_exceeded",{"event":"limited","limited_by":"user","retry_after":2}]`,
		`437[{"error":"rate_limited","retry_after":2}]`,
	}, frames[0])
	assert.Equal(t, frames[0], frames[1], "lanes must not change the rate-limit response")
}

func TestLanes_AuthRejectionUnchanged(t *testing.T) {
	bothModes(t, lanes.Table{}, func(t *testing.T) {
		h := newHarness(t)
		c := h.connect(t)

		h.auth.deny.Store(true)
		c.emit("ok")
		c.expectClosed()
		require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
		assert.Empty(t, h.responder.internalErrors())
	})
}

func TestLanes_DisconnectDropsQueuedAndRunsCleanup(t *testing.T) {
	m := useLanes(t, lanes.Table{"slow": lanes.Chat}, lanes.Config{})
	release := make(chan struct{})
	rec := &recorder{}
	h := newHarness(t, listener("slow", func(*socket.Socket, []any) {
		rec.add("ran")
		<-release
	}))
	c := h.connect(t)

	for i := 0; i < 11; i++ {
		c.write(`42["slow",{}]`)
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 1 }, testWait, time.Millisecond)
	// 11 when all events arrive before the worker pops the first one.
	require.Eventually(t, func() bool { return m.MaxQueueDepth.Load() >= 10 }, testWait, time.Millisecond)

	_ = c.conn.Close()
	require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
	assert.Equal(t, int64(10), m.Dropped.Load())

	close(release)
	require.Eventually(t, func() bool { return m.Workers.Load() == 0 }, testWait, time.Millisecond)
	assert.Len(t, rec.snapshot(), 1, "queued events must not run after disconnect")
}

func TestLanes_PanicInLaneIsRecoveredAndLaneContinues(t *testing.T) {
	m := useLanes(t, lanes.Table{"panicky": lanes.Chat, "boom": lanes.Chat}, lanes.Config{})
	rec := &recorder{}
	h := newHarness(t, listener("panicky", func(_ *socket.Socket, args []any) {
		rec.add(payloadField(args, "n"))
	}))
	c := h.connect(t)

	// protectListeners already contains handler panics; the lane must keep
	// FIFO for the events around one anyway.
	for i := 0; i < 5; i++ {
		c.write(fmt.Sprintf(`42["panicky",{"n":%d}]`, i))
	}
	c.emit("boom")
	for i := 5; i < 10; i++ {
		c.write(fmt.Sprintf(`42["panicky",{"n":%d}]`, i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 10 }, testWait, 10*time.Millisecond)
	assert.Equal(t, []string{"0", "1", "2", "3", "4", "5", "6", "7", "8", "9"}, rec.snapshot())
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)
	assert.Zero(t, m.Panics.Load(), "handler panic is recovered by protectListeners, not the lane")
	c.ping()
}

func TestLanes_StuckDownstreamClosesSocketAtAbandonLimit(t *testing.T) {
	m := useLanes(t, lanes.Table{"stuck": lanes.Chat}, lanes.Config{EventTimeout: 30 * time.Millisecond, AbandonLimitAction: lanes.AbandonClose})
	release := make(chan struct{})
	var started sync.WaitGroup
	h := newHarness(t, listener("stuck", func(*socket.Socket, []any) {
		started.Done()
		<-release
	}))
	c := h.connect(t)

	started.Add(2)
	for i := 0; i < 20; i++ {
		c.write(`42["stuck",{}]`)
	}
	c.expectClosed()
	require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
	assert.EqualValues(t, 1, m.AbandonLimits.Load())
	assert.EqualValues(t, 2, m.Timeouts.Load(), "the second timeout closes the socket")
	assert.EqualValues(t, 2, m.AbandonedNow.Load(), "only two handlers left running")
	assert.EqualValues(t, 18, m.Dropped.Load(), "the rest of the queue is dropped")

	close(release)
	started.Wait()
	require.Eventually(t, func() bool { return m.AbandonedNow.Load() == 0 && m.Workers.Load() == 0 }, testWait, time.Millisecond)
}

func TestLanes_StuckDownstreamRejectsLaneAndKeepsSocket(t *testing.T) {
	m := useLanes(t, lanes.Table{"stuck": lanes.Chat, "after": lanes.Chat}, lanes.Config{EventTimeout: 30 * time.Millisecond, MaxPauseMultiplier: 1000})
	release := make(chan struct{})
	rec := &recorder{}
	h := newHarness(t,
		listener("stuck", func(*socket.Socket, []any) {
			rec.add("stuck")
			<-release
		}),
		listener("after", func(_ *socket.Socket, args []any) {
			rec.add("after:" + payloadField(args, "n"))
		}),
	)
	c := h.connect(t)

	overloaded := `[{"error":"overloaded","retry_after":1}]`
	c.write(`42["stuck",{}]`)
	c.write(`42["stuck",{}]`)
	c.write(`421["after",{"n":0}]`) // queued behind the second stuck event
	assert.Equal(t, "431"+overloaded, c.expect("ack for the event queued at the limit",
		func(f string) bool { return strings.HasPrefix(f, "431") }))
	c.write(`422["after",{"n":1}]`) // admitted while the lane rejects
	assert.Equal(t, "432"+overloaded, c.expect("ack for a new event during the window",
		func(f string) bool { return strings.HasPrefix(f, "432") }))
	c.ping() // the default lane keeps working and the socket is connected

	assert.EqualValues(t, 1, m.AbandonRejects.Load())
	assert.EqualValues(t, 1, m.AbandonLimits.Load())
	assert.EqualValues(t, 2, m.Timeouts.Load())
	assert.Zero(t, h.disconnects.Load(), "reject mode keeps the socket")

	close(release)
	require.Eventually(t, func() bool { return m.AbandonedNow.Load() == 0 }, testWait, time.Millisecond)
	c.write(`42["after",{"n":2}]`)
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 3 }, testWait, time.Millisecond)
	assert.Equal(t, []string{"stuck", "stuck", "after:2"}, rec.snapshot(), "rejected events never ran; the lane resumed")
	c.ping()
}
