package handler

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
)

// receiptTable mirrors the production assignment of the events used below
// (cmd/gateway socketLaneTable, checked by
// TestSocketLanes_ReceiptLaneHoldsOnlyDirectChatReceipts).
func receiptTable() lanes.Table {
	return lanes.Table{
		event.DirectMessageSend:         lanes.Chat,
		event.EditDirectMessage:         lanes.Chat,
		event.DirectMessageDeliveredAck: lanes.Receipt,
		event.DirectMessageSeenAck:      lanes.Receipt,
		event.Heartbeat:                 lanes.Presence,
	}
}

func frame(ev string, n int) string { return fmt.Sprintf(`42["%s",{"n":%d}]`, ev, n) }

// signal returns a listener that reports every handled event's n on ch.
func signal(ev string, ch chan<- string) funcRegistrar {
	return listener(ev, func(_ *socket.Socket, args []any) { ch <- ev + ":" + payloadField(args, "n") })
}

func waitFor(t *testing.T, ch <-chan string, want string) {
	t.Helper()
	select {
	case got := <-ch:
		require.Equal(t, want, got)
	case <-time.After(testWait):
		t.Fatalf("timed out waiting for %s", want)
	}
}

func TestLanes_ReceiptFIFO_DeliveredBeforeSeenAndSeenWatermarks(t *testing.T) {
	const n = 100
	useLanes(t, receiptTable(), lanes.Config{QueueCapacity: 512})
	rec := &recorder{}
	h := newHarness(t,
		listener(event.DirectMessageDeliveredAck, func(_ *socket.Socket, args []any) {
			jitter(time.Millisecond)
			rec.add("delivered:" + payloadField(args, "n"))
		}),
		listener(event.DirectMessageSeenAck, func(_ *socket.Socket, args []any) {
			jitter(time.Millisecond)
			rec.add("seen:" + payloadField(args, "n"))
		}),
	)
	c := h.connect(t)

	// delivered(i) -> seen(i) for the same message, and seen(i) -> seen(i+1).
	var want []string
	for i := 0; i < n; i++ {
		c.write(frame(event.DirectMessageDeliveredAck, i))
		c.write(frame(event.DirectMessageSeenAck, i))
		want = append(want, fmt.Sprintf("delivered:%d", i), fmt.Sprintf("seen:%d", i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 2*n }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, want, rec.snapshot())
}

func TestLanes_ReceiptsRunWhileChatIsBlocked(t *testing.T) {
	useLanes(t, receiptTable(), lanes.Config{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	sendStarted := make(chan string, 1)
	receipts := make(chan string, 4)
	h := newHarness(t,
		listener(event.DirectMessageSend, func(_ *socket.Socket, args []any) {
			sendStarted <- "send:" + payloadField(args, "n")
			<-release
		}),
		signal(event.DirectMessageDeliveredAck, receipts),
		signal(event.DirectMessageSeenAck, receipts),
	)
	c := h.connect(t)

	c.write(frame(event.DirectMessageSend, 0))
	waitFor(t, sendStarted, "send:0")
	c.write(frame(event.DirectMessageSend, 1)) // queued behind the blocked send
	c.write(frame(event.DirectMessageDeliveredAck, 0))
	c.write(frame(event.DirectMessageSeenAck, 0))
	waitFor(t, receipts, event.DirectMessageDeliveredAck+":0")
	waitFor(t, receipts, event.DirectMessageSeenAck+":0")
}

func TestLanes_SendsRunWhileReceiptIsBlocked(t *testing.T) {
	useLanes(t, receiptTable(), lanes.Config{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	seenStarted := make(chan string, 1)
	sends := make(chan string, 4)
	h := newHarness(t,
		listener(event.DirectMessageSeenAck, func(_ *socket.Socket, args []any) {
			seenStarted <- "seen:" + payloadField(args, "n")
			<-release
		}),
		signal(event.DirectMessageSend, sends),
		signal(event.EditDirectMessage, sends),
	)
	c := h.connect(t)

	c.write(frame(event.DirectMessageSeenAck, 0))
	waitFor(t, seenStarted, "seen:0")
	c.write(frame(event.DirectMessageSeenAck, 1)) // queued behind the blocked receipt
	c.write(frame(event.DirectMessageSend, 0))
	c.write(frame(event.EditDirectMessage, 0))
	waitFor(t, sends, event.DirectMessageSend+":0")
	waitFor(t, sends, event.EditDirectMessage+":0")
}

func TestLanes_ChatOrderUnchangedWithReceiptLane(t *testing.T) {
	const n = 100
	useLanes(t, receiptTable(), lanes.Config{QueueCapacity: 512})
	rec := &recorder{}
	h := newHarness(t,
		listener(event.DirectMessageSend, func(_ *socket.Socket, args []any) {
			jitter(2 * time.Millisecond)
			rec.add("send:" + payloadField(args, "n"))
		}),
		listener(event.EditDirectMessage, func(_ *socket.Socket, args []any) {
			rec.add("edit:" + payloadField(args, "n"))
		}),
		listener(event.DirectMessageSeenAck, func(*socket.Socket, []any) {}),
	)
	c := h.connect(t)

	var want []string
	for i := 0; i < n; i++ {
		c.write(frame(event.DirectMessageSend, i))
		c.write(frame(event.DirectMessageSeenAck, i)) // other lane, must not disturb chat order
		c.write(frame(event.EditDirectMessage, i))
		want = append(want, fmt.Sprintf("send:%d", i), fmt.Sprintf("edit:%d", i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 2*n }, 10*time.Second, 10*time.Millisecond)
	assert.Equal(t, want, rec.snapshot())
}

func TestLanes_DisconnectDropsQueuedReceipts(t *testing.T) {
	m := useLanes(t, receiptTable(), lanes.Config{})
	release := make(chan struct{})
	rec := &recorder{}
	h := newHarness(t, listener(event.DirectMessageSeenAck, func(*socket.Socket, []any) {
		rec.add("ran")
		<-release
	}))
	c := h.connect(t)
	base := runtime.NumGoroutine()

	for i := 0; i < 11; i++ {
		c.write(frame(event.DirectMessageSeenAck, i))
	}
	require.Eventually(t, func() bool { return len(rec.snapshot()) == 1 }, testWait, time.Millisecond)
	require.Eventually(t, func() bool { return m.MaxQueueDepth.Load() >= 10 }, testWait, time.Millisecond)

	_ = c.conn.Close()
	require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
	assert.Equal(t, int64(10), m.Dropped.Load())

	close(release)
	require.Eventually(t, func() bool { return m.Workers.Load() == 0 }, testWait, time.Millisecond)
	assert.Len(t, rec.snapshot(), 1, "queued receipts must not run after disconnect")
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= base }, testWait, 10*time.Millisecond,
		"goroutines back to the connected-idle baseline")
}

// A never-returning receipt handler: the receipt lane is rejected first,
// chat and presence keep working during the pause, and the socket is
// closed once the pause outlives the max pause.
func TestLanes_StuckReceiptPausesLaneThenClosesAfterMaxPause(t *testing.T) {
	const timeout, mult = 50 * time.Millisecond, 20 // max pause 1 s
	m := useLanes(t, receiptTable(), lanes.Config{EventTimeout: timeout, MaxPauseMultiplier: mult})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	other := make(chan string, 4)
	h := newHarness(t,
		listener(event.DirectMessageSeenAck, func(*socket.Socket, []any) { <-release }),
		signal(event.DirectMessageSend, other),
		signal(event.Heartbeat, other),
	)
	c := h.connect(t)
	base := runtime.NumGoroutine()

	overloaded := `[{"error":"overloaded","retry_after":1}]`
	c.write(frame(event.DirectMessageSeenAck, 0))
	c.write(frame(event.DirectMessageSeenAck, 1))
	c.write(`421["` + event.DirectMessageSeenAck + `",{"n":2}]`) // queued behind seen:1
	assert.Equal(t, "431"+overloaded, c.expect("ack for the receipt queued at the limit",
		func(f string) bool { return strings.HasPrefix(f, "431") }))
	pausedAt := time.Now()
	assert.EqualValues(t, 1, m.AbandonRejects.Load())
	assert.EqualValues(t, 1, m.PausedNow.Load())

	c.write(frame(event.DirectMessageSend, 0))
	waitFor(t, other, event.DirectMessageSend+":0")
	c.write(frame(event.Heartbeat, 0))
	waitFor(t, other, event.Heartbeat+":0")
	c.write(`422["` + event.DirectMessageSeenAck + `",{"n":3}]`)
	assert.Equal(t, "432"+overloaded, c.expect("ack for a new receipt during the pause",
		func(f string) bool { return strings.HasPrefix(f, "432") }))
	assert.Zero(t, h.disconnects.Load(), "chat and presence worked while receipt was paused")

	c.expectClosed()
	assert.GreaterOrEqual(t, time.Since(pausedAt), timeout*mult-50*time.Millisecond, "closed only after the max pause")
	require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
	assert.EqualValues(t, 2, m.AbandonLimits.Load(), "one reject, then one close")
	assert.EqualValues(t, 1, m.AbandonRejects.Load())
	assert.Zero(t, m.PausedNow.Load())
	assert.LessOrEqual(t, m.PeakAbandoned.Load(), int64(2), "at most two stuck handlers in the lane")
	require.Eventually(t, func() bool { return runtime.NumGoroutine() <= base+2 }, testWait, 10*time.Millisecond,
		"only the two stuck handlers remain")
}

func TestLanes_ReceiptRateLimitRejectionUnchanged(t *testing.T) {
	harnessLimited.Store(event.DirectMessageSeenAck, true)
	t.Cleanup(func() { harnessLimited.Delete(event.DirectMessageSeenAck) })
	var frames [2][]string
	i := 0
	bothModes(t, receiptTable(), func(t *testing.T) {
		rec := &recorder{}
		h := newHarness(t, listener(event.DirectMessageSeenAck, func(*socket.Socket, []any) { rec.add("ran") }))
		c := h.connect(t)

		c.write(`427["` + event.DirectMessageSeenAck + `",{}]`)
		frames[i] = c.collect("rate-limit ack", func(f string) bool { return strings.HasPrefix(f, "437") })
		i++
		c.ping()
		assert.Empty(t, rec.snapshot(), "rate-limited receipt must not run")
	})
	assert.Equal(t, []string{
		`42["rate_limit_exceeded",{"event":"` + event.DirectMessageSeenAck + `","limited_by":"user","retry_after":2}]`,
		`437[{"error":"rate_limited","retry_after":2}]`,
	}, frames[0])
	assert.Equal(t, frames[0], frames[1], "the receipt lane must not change the rate-limit response")
}

func TestLanes_ReceiptAuthRejectionUnchanged(t *testing.T) {
	var frames [2][]string
	i := 0
	bothModes(t, receiptTable(), func(t *testing.T) {
		rec := &recorder{}
		h := newHarness(t, listener(event.DirectMessageDeliveredAck, func(*socket.Socket, []any) { rec.add("ran") }))
		c := h.connect(t)

		h.auth.deny.Store(true)
		c.write(`427["` + event.DirectMessageDeliveredAck + `",{}]`)
		frames[i] = c.untilClosed()
		i++
		require.Eventually(t, func() bool { return h.disconnects.Load() == 1 }, testWait, 10*time.Millisecond)
		assert.Empty(t, rec.snapshot(), "denied receipt must not run")
		assert.Empty(t, h.responder.internalErrors())
	})
	assert.Equal(t, frames[0], frames[1], "the receipt lane must not change the auth rejection")
}

// untilClosed returns every frame until the connection or namespace
// closes. The transport-close frames themselves ("41" / "1") are not
// returned: whether the reader sees one before the TCP teardown wins is
// a race on the server's side, so including them makes same-behavior
// comparisons flaky; the disconnect itself is asserted separately via
// h.disconnects.
func (c *client) untilClosed() []string {
	c.t.Helper()
	deadline := time.After(testWait)
	var seen []string
	for {
		select {
		case f, ok := <-c.frames:
			if !ok {
				return seen
			}
			if f == "41" || f == "1" {
				return seen
			}
			seen = append(seen, f)
		case <-deadline:
			c.t.Fatalf("socket was not disconnected; seen %q", seen)
		}
	}
}
