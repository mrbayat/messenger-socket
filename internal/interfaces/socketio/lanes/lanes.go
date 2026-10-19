// Package lanes runs the inbound events of one Socket.IO socket through a
// small, fixed set of bounded FIFO lanes.
//
// Guarantees:
//   - FIFO per socket, per lane: at most one worker runs a lane at a time.
//   - Lanes of the same socket, and all lanes of different sockets, run
//     concurrently. There is no global queue or lock.
//   - Admission (Enqueue) never blocks and never starts more than one
//     goroutine per lane; a full lane rejects the event.
//   - Workers are started on demand and exit as soon as their lane is
//     empty, so an idle socket holds no goroutines.
//
// A Set is created gated: events are queued but not run until Open. Close
// drops queued events, cancels the per-socket context and rejects later
// admissions; it never waits for in-flight work.
//
// An event that outlives the event timeout is abandoned: it keeps running
// and a new worker continues the lane. If the lane times out again while
// a previously abandoned event is still running (the abandon limit), the
// lane stops running events, so a downstream that never answers costs at
// most two stuck handlers per lane. Config.AbandonLimitAction decides what
// happens then: AbandonReject rejects the lane's queued and new events as
// Overflow until every abandoned event of the lane returned, and then the
// lane resumes; AbandonClose closes the Set and calls
// Options.OnAbandonLimit. A lane paused by AbandonReject for longer than
// Config.MaxPauseMultiplier × the event timeout escalates to AbandonClose.
package lanes

import (
	"context"
	"errors"
	"log/slog"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/matfagroup/otelkit/logkit"
)

// Lane identifies one ordered queue of a socket.
type Lane uint8

const (
	Presence Lane = iota
	// Chat is send / edit / chat join+leave — message flow and room
	// membership. Kept apart from deletes and pins so a slow clear
	// or pin sync cannot stall new sends.
	Chat
	// ChatDelete is clear-chat and delete-* sync mutations.
	ChatDelete
	// ChatPin is pin/unpin message plus pin-chat / archive-chat sync.
	ChatPin
	Receipt
	Call
	// Group is group-messaging reads/writes (fence, later send/keys).
	// Separate from Chat so a slow GMS call cannot stall direct-chat
	// traffic, and group events stay ordered among themselves.
	Group
	Default

	numLanes
)

// All lists every lane in index order.
func All() []Lane {
	return []Lane{Presence, Chat, ChatDelete, ChatPin, Receipt, Call, Group, Default}
}

func (l Lane) String() string {
	switch l {
	case Presence:
		return "presence"
	case Chat:
		return "chat"
	case ChatDelete:
		return "chat_delete"
	case ChatPin:
		return "chat_pin"
	case Receipt:
		return "receipt"
	case Call:
		return "call"
	case Group:
		return "group"
	default:
		return "default"
	}
}

// ParseLane returns the lane whose String() is name.
func ParseLane(name string) (Lane, bool) {
	for _, l := range All() {
		if l.String() == name {
			return l, true
		}
	}
	return 0, false
}

// Table maps an inbound event name to its lane. Events missing from the
// table use Default, so no event bypasses ordering.
type Table map[string]Lane

// LaneFor returns the lane for event.
func (t Table) LaneFor(event string) Lane {
	if l, ok := t[event]; ok && l < numLanes {
		return l
	}
	return Default
}

const (
	// DefaultQueueCapacity is the per-lane capacity used when none is set.
	DefaultQueueCapacity = 100
	// DefaultEventTimeout must stay above the sequential downstream
	// deadlines of DIRECT_MESSAGE_SEND, block check (5s gRPC) + AppendBatch
	// (10s gRPC) = 15s, plus headroom for middleware and scheduling.
	DefaultEventTimeout = 20 * time.Second
	// DefaultMaxPauseMultiplier bounds an AbandonReject pause to this many
	// event timeouts.
	DefaultMaxPauseMultiplier = 3

	// queues whose backing array grew past this are released when drained,
	// so a socket that once burst does not keep the memory while idle.
	releaseCap = 16
)

// Config is shared by every Set.
type Config struct {
	// QueueCapacity bounds each lane; <= 0 means DefaultQueueCapacity.
	QueueCapacity int
	// CapacityOverrides replaces QueueCapacity for specific lanes.
	CapacityOverrides map[Lane]int
	// EventTimeout bounds how long a lane waits for one event; <= 0 means
	// DefaultEventTimeout.
	EventTimeout time.Duration
	// OverflowDisconnectAfter calls Options.OnOverflowLimit after this many
	// consecutive overflows on a socket; 0 disables it. Rejections caused
	// by the abandon limit do not count.
	OverflowDisconnectAfter int
	// AbandonLimitAction is applied when a lane hits the abandon limit.
	AbandonLimitAction AbandonLimitAction
	// MaxPauseMultiplier × EventTimeout is the longest a lane may stay
	// paused by AbandonReject before the Set is closed as with
	// AbandonClose; <= 0 means DefaultMaxPauseMultiplier.
	MaxPauseMultiplier int
}

// AbandonLimitAction is what a lane does when it times out while a
// previously abandoned event of the same lane is still running.
type AbandonLimitAction uint8

const (
	// AbandonReject rejects the lane's queued and new events as Overflow
	// until every abandoned event of the lane returned. The default.
	AbandonReject AbandonLimitAction = iota
	// AbandonClose closes the Set and calls Options.OnAbandonLimit.
	AbandonClose
)

func (a AbandonLimitAction) String() string {
	if a == AbandonClose {
		return "close"
	}
	return "reject"
}

// ParseAbandonLimitAction parses "reject" or "close"; "" means reject.
func ParseAbandonLimitAction(s string) (AbandonLimitAction, bool) {
	switch s {
	case "", "reject":
		return AbandonReject, true
	case "close":
		return AbandonClose, true
	}
	return 0, false
}

// CapacityFor returns the effective capacity of lane l.
func (c Config) CapacityFor(l Lane) int {
	if n, ok := c.CapacityOverrides[l]; ok && n > 0 {
		return n
	}
	if c.QueueCapacity > 0 {
		return c.QueueCapacity
	}
	return DefaultQueueCapacity
}

func (c Config) eventTimeout() time.Duration {
	if c.EventTimeout > 0 {
		return c.EventTimeout
	}
	return DefaultEventTimeout
}

// MaxPause returns how long an AbandonReject pause may last.
func (c Config) MaxPause() time.Duration {
	n := c.MaxPauseMultiplier
	if n <= 0 {
		n = DefaultMaxPauseMultiplier
	}
	return time.Duration(n) * c.eventTimeout()
}

// Result is the outcome of an admission.
type Result uint8

const (
	Accepted Result = iota
	// Overflow means the lane was full.
	Overflow
	// Closed means the socket's lanes were already closed.
	Closed
)

// Event is one inbound event.
type Event struct {
	// Name is used for logs only.
	Name string
	// Run executes the event to completion on the calling goroutine. ctx
	// is cancelled when the event times out or the socket disconnects.
	Run func(ctx context.Context)
	// Reject, if set, is called synchronously when admission fails.
	Reject func(Result)
	// OnPanic, if set, is called after a panic in Run was recovered.
	OnPanic func()
}

// Options are per-Set knobs.
type Options struct {
	// ID identifies the socket in logs.
	ID      string
	Metrics Metrics
	// OnOverflowLimit runs once, on its own goroutine, when
	// Config.OverflowDisconnectAfter consecutive overflows happened.
	OnOverflowLimit func()
	// OnAbandonLimit runs once, on its own goroutine, after the Set closed
	// itself because a lane timed out while its previously abandoned event
	// was still running (AbandonClose), or stayed paused longer than the
	// max pause (AbandonReject).
	OnAbandonLimit func()
}

// Set holds the lanes of one socket.
type Set struct {
	ctx       context.Context
	cancel    context.CancelFunc
	cfg       Config
	timeout   time.Duration
	maxPause  time.Duration
	id        string
	metrics   Metrics
	onLimit   func()
	onAbandon func()

	lanes [numLanes]lane

	closeOnce      sync.Once
	limitOnce      sync.Once
	abandonOnce    sync.Once
	overflowStreak atomic.Int64
}

type lane struct {
	set      *Set
	id       Lane
	capacity int

	// mu guards the fields below. It is never held while running an event
	// or doing I/O.
	mu      sync.Mutex
	queue   []queued
	head    int
	running bool
	gated   bool
	closed  bool
	// gen identifies the current worker. A timed-out worker is replaced by
	// bumping gen; the stale worker exits when its event finally returns.
	gen uint64
	// abandoned counts events of this lane still running after their
	// lane stopped waiting for them.
	abandoned int
	// rejecting is set at the abandon limit with AbandonReject and cleared
	// when abandoned drops to 0 or the Set closes. While set, the queue is
	// empty, no worker runs and admissions return Overflow.
	rejecting bool
	// pauseTimer closes the Set if rejecting outlives Config.MaxPause;
	// pauseSeq tells a stale timer from the current pause.
	pauseTimer *time.Timer
	pauseSeq   uint64
}

type queued struct {
	ev Event
	at time.Time
}

// execState is guarded by the owning lane's mu.
type execState struct {
	done      bool
	abandoned bool
}

// NewSet returns a gated Set whose context derives from parent.
func NewSet(parent context.Context, cfg Config, opts Options) *Set {
	ctx, cancel := context.WithCancel(parent)
	m := opts.Metrics
	if m == nil {
		m = NoopMetrics{}
	}
	s := &Set{
		ctx:       ctx,
		cancel:    cancel,
		cfg:       cfg,
		timeout:   cfg.eventTimeout(),
		maxPause:  cfg.MaxPause(),
		id:        opts.ID,
		metrics:   m,
		onLimit:   opts.OnOverflowLimit,
		onAbandon: opts.OnAbandonLimit,
	}
	for i := range s.lanes {
		s.lanes[i] = lane{set: s, id: Lane(i), capacity: cfg.CapacityFor(Lane(i)), gated: true}
	}
	return s
}

// Context is cancelled by Close.
func (s *Set) Context() context.Context { return s.ctx }

// Enqueue admits ev into lane id without blocking.
func (s *Set) Enqueue(id Lane, ev Event) Result {
	if id >= numLanes {
		id = Default
	}
	l := &s.lanes[id]
	res, depth, gen, start, rejecting := l.push(ev)
	switch res {
	case Accepted:
		s.overflowStreak.Store(0)
		s.metrics.QueueDepth(id, depth)
		if start {
			go l.work(gen)
		}
	case Overflow:
		s.metrics.Overflow(id)
		if ev.Reject != nil {
			ev.Reject(res)
		}
		if !rejecting {
			s.noteOverflow()
		}
	case Closed:
		if ev.Reject != nil {
			ev.Reject(res)
		}
	}
	return res
}

// Open lets queued and future events run. Idempotent.
func (s *Set) Open() {
	for i := range s.lanes {
		l := &s.lanes[i]
		l.mu.Lock()
		l.gated = false
		start := !l.closed && !l.running && l.lenLocked() > 0
		if start {
			l.running = true
		}
		gen := l.gen
		l.mu.Unlock()
		if start {
			go l.work(gen)
		}
	}
}

// Close drops queued events, rejects future admissions and cancels the
// per-socket context. It does not wait for running events. Idempotent.
func (s *Set) Close() {
	s.closeOnce.Do(func() {
		for i := range s.lanes {
			l := &s.lanes[i]
			l.mu.Lock()
			l.closed = true
			dropped := l.lenLocked()
			l.queue = nil
			l.head = 0
			unpaused := l.unpauseLocked()
			l.mu.Unlock()
			if dropped > 0 {
				s.metrics.DroppedOnDisconnect(l.id, dropped)
			}
			if unpaused {
				s.metrics.Paused(l.id, -1)
			}
		}
		s.cancel()
	})
}

func (s *Set) noteOverflow() {
	limit := s.cfg.OverflowDisconnectAfter
	if limit <= 0 || s.overflowStreak.Add(1) < int64(limit) {
		return
	}
	s.limitOnce.Do(func() {
		if s.onLimit != nil {
			go s.onLimit()
		}
	})
}

func (l *lane) lenLocked() int { return len(l.queue) - l.head }

// unpauseLocked ends an AbandonReject pause and reports whether there was
// one.
func (l *lane) unpauseLocked() bool {
	if !l.rejecting {
		return false
	}
	l.rejecting = false
	if l.pauseTimer != nil {
		l.pauseTimer.Stop()
		l.pauseTimer = nil
	}
	return true
}

func (l *lane) push(ev Event) (res Result, depth int, gen uint64, start, rejecting bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return Closed, 0, 0, false, false
	}
	if l.rejecting {
		return Overflow, 0, 0, false, true
	}
	if l.lenLocked() >= l.capacity {
		return Overflow, l.lenLocked(), 0, false, false
	}
	if l.head > 0 && len(l.queue) == cap(l.queue) {
		n := copy(l.queue, l.queue[l.head:])
		clear(l.queue[n:])
		l.queue = l.queue[:n]
		l.head = 0
	}
	l.queue = append(l.queue, queued{ev: ev, at: time.Now()})
	depth = l.lenLocked()
	if l.running || l.gated {
		return Accepted, depth, 0, false, false
	}
	l.running = true
	return Accepted, depth, l.gen, true, false
}

func (l *lane) popLocked() (queued, int, bool) {
	if l.head == len(l.queue) {
		return queued{}, 0, false
	}
	q := l.queue[l.head]
	l.queue[l.head] = queued{}
	l.head++
	if l.head == len(l.queue) {
		if cap(l.queue) > releaseCap {
			l.queue = nil
		} else {
			l.queue = l.queue[:0]
		}
		l.head = 0
	}
	return q, l.lenLocked(), true
}

func (l *lane) work(gen uint64) {
	m := l.set.metrics
	m.ActiveWorkers(l.id, 1)
	defer m.ActiveWorkers(l.id, -1)
	for {
		l.mu.Lock()
		if l.gen != gen {
			l.mu.Unlock()
			return
		}
		if l.closed {
			l.running = false
			l.mu.Unlock()
			return
		}
		q, depth, ok := l.popLocked()
		if !ok {
			l.running = false
			l.mu.Unlock()
			return
		}
		l.mu.Unlock()
		m.QueueDepth(l.id, depth)
		if !l.exec(q) {
			return
		}
	}
}

// exec runs one event and reports whether this goroutine still owns the
// lane (false once the event was abandoned on timeout or disconnect).
func (l *lane) exec(q queued) bool {
	s := l.set
	start := time.Now()
	s.metrics.Wait(l.id, start.Sub(q.at))

	ctx, cancel := context.WithTimeout(s.ctx, s.timeout)
	st := &execState{}
	stop := context.AfterFunc(ctx, func() { l.abandon(ctx, st) })
	l.run(ctx, q.ev)
	stop()
	cancel()

	l.mu.Lock()
	st.done = true
	abandoned := st.abandoned
	unpaused := false
	if abandoned {
		l.abandoned--
		if l.abandoned == 0 {
			unpaused = l.unpauseLocked()
		}
	}
	l.mu.Unlock()

	if unpaused {
		s.metrics.Paused(l.id, -1)
	}
	s.metrics.Process(l.id, time.Since(start))
	if abandoned {
		s.metrics.Abandoned(l.id, -1)
		return false
	}
	return true
}

// abandon releases the lane from an event that is still running after its
// context ended. The event keeps running (it cannot be interrupted); a new
// worker takes over the rest of the queue, unless the lane already holds
// an abandoned event, in which case Config.AbandonLimitAction applies.
func (l *lane) abandon(ctx context.Context, st *execState) {
	timedOut := errors.Is(ctx.Err(), context.DeadlineExceeded)
	closeAtLimit := l.set.cfg.AbandonLimitAction == AbandonClose
	l.mu.Lock()
	if st.done {
		l.mu.Unlock()
		return
	}
	st.abandoned = true
	limit := timedOut && l.abandoned > 0
	l.abandoned++
	l.gen++
	gen := l.gen
	var rejected []queued
	reject := limit && !closeAtLimit && !l.closed && !l.rejecting
	if reject {
		l.rejecting = true
		rejected = l.queue[l.head:]
		l.queue = nil
		l.head = 0
		l.pauseSeq++
		seq := l.pauseSeq
		l.pauseTimer = time.AfterFunc(l.set.maxPause, func() { l.pauseExpired(seq) })
	}
	start := !l.closed && !limit && l.lenLocked() > 0
	// With AbandonClose, running stays true so no worker restarts before
	// Close.
	if !start && !(limit && closeAtLimit) {
		l.running = false
	}
	l.mu.Unlock()

	m := l.set.metrics
	if timedOut {
		m.Timeout(l.id)
		slog.Warn("socket lane event timed out; continuing with next event",
			slog.String("socket_id", l.set.id),
			slog.String("lane", l.id.String()),
			slog.Duration("timeout", l.set.timeout),
			logkit.Component("socketio"),
		)
	}
	m.Abandoned(l.id, 1)
	switch {
	case reject:
		l.rejectAtLimit(rejected)
	case limit && closeAtLimit:
		l.set.abandonLimit(l.id, "socket lane timed out again while its previous event is still running; closing socket")
	case start:
		go l.work(gen)
	}
}

// rejectAtLimit answers the events that were queued when the lane hit the
// abandon limit with AbandonReject.
func (l *lane) rejectAtLimit(rejected []queued) {
	s := l.set
	s.metrics.AbandonLimit(l.id, AbandonReject)
	s.metrics.Paused(l.id, 1)
	slog.Warn("socket lane timed out again while its previous event is still running; rejecting its events until they return",
		slog.String("socket_id", s.id),
		slog.String("lane", l.id.String()),
		slog.Duration("timeout", s.timeout),
		slog.Duration("max_pause", s.maxPause),
		slog.Int("rejected_queued", len(rejected)),
		logkit.Component("socketio"),
	)
	for _, q := range rejected {
		s.metrics.Overflow(l.id)
		if q.ev.Reject != nil {
			q.ev.Reject(Overflow)
		}
	}
}

// pauseExpired escalates an AbandonReject pause that outlived the max
// pause to AbandonClose. seq ignores a timer of an already ended pause.
func (l *lane) pauseExpired(seq uint64) {
	l.mu.Lock()
	expired := l.rejecting && l.pauseSeq == seq && !l.closed
	l.mu.Unlock()
	if expired {
		l.set.abandonLimit(l.id, "socket lane stayed paused longer than the max pause; closing socket")
	}
}

// abandonLimit closes the Set after lane id timed out while it still held
// an abandoned event (AbandonClose) or stayed paused past the max pause.
func (s *Set) abandonLimit(id Lane, msg string) {
	s.abandonOnce.Do(func() {
		s.metrics.AbandonLimit(id, AbandonClose)
		slog.Warn(msg,
			slog.String("socket_id", s.id),
			slog.String("lane", id.String()),
			slog.Duration("timeout", s.timeout),
			slog.Duration("max_pause", s.maxPause),
			logkit.Component("socketio"),
		)
		s.Close()
		if s.onAbandon != nil {
			go s.onAbandon()
		}
	})
}

func (l *lane) run(ctx context.Context, ev Event) {
	defer func() {
		r := recover()
		if r == nil {
			return
		}
		l.set.metrics.Panic(l.id)
		slog.Error("socket lane panic",
			slog.String("socket_id", l.set.id),
			slog.String("lane", l.id.String()),
			slog.String("event", ev.Name),
			slog.Any("panic", r),
			slog.String("stack", string(debug.Stack())),
			logkit.Component("socketio"),
		)
		if ev.OnPanic != nil {
			defer func() { _ = recover() }()
			ev.OnPanic()
		}
	}()
	ev.Run(ctx)
}
