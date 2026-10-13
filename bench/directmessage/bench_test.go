// Package directmessage benchmarks DIRECT_MESSAGE_SEND through the real
// gateway path (Engine.IO → Install's auth middleware → the real
// DIRECT_MESSAGE_SEND handler → dispatcher → socket emit), with ordered
// lanes enabled and disabled. Only the downstream ports are faked: the
// device event store's AppendBatch sleeps for the configured latency; the
// block check, cross-device routing and push notification return at once.
//
// The matrix is skipped unless LANES_BENCH=1:
//
//	LANES_BENCH=1 go test -run TestDirectMessageMatrix -v -timeout 90m ./bench/directmessage/
//
// Optional: LANES_BENCH_SOCKETS=1,1000  LANES_BENCH_RATES=1,10,50,100,500
// LANES_BENCH_LATENCIES=1ms,10ms,50ms  LANES_BENCH_DURATION=3s
// LANES_BENCH_EVENT_TIMEOUT (default lanes.DefaultEventTimeout)
// LANES_BENCH_ON_ABANDON_LIMIT=reject|close (default reject)
// LANES_BENCH_MAX_PAUSE_MULTIPLIER (default lanes.DefaultMaxPauseMultiplier)
// LANES_BENCH_GOROUTINE_DUMP=/path LANES_BENCH_GOROUTINE_DUMP_MIN=50000
// LANES_BENCH_TRACE=/path (flight-recorder trace at the same threshold).
//
// The client times DIRECT_MESSAGE_SEND → DIRECT_MESSAGE_SEND_RESPONSE as
// the ACK latency.
package directmessage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/zishang520/engine.io/v2/events"
	eiotypes "github.com/zishang520/engine.io/v2/types"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/dispatcher"
	routinguc "socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/application/service/chatstateack"
	"socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/directmessageid"
	"socket-gateway-service/internal/application/service/directmessageresponse"
	"socket-gateway-service/internal/application/service/directmessageseenackvalidator"
	"socket-gateway-service/internal/application/service/directmessagesendersync"
	"socket-gateway-service/internal/application/service/directmessagesendpersist"
	"socket-gateway-service/internal/application/service/directmessagevalidator"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/messagestate"
	"socket-gateway-service/internal/domain/routing"
	"socket-gateway-service/internal/infrastructure/routing/localdispatch"
	uuidinfra "socket-gateway-service/internal/infrastructure/uuid"
	"socket-gateway-service/internal/interfaces/socketio/handler"
	"socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessageseenack"
	"socket-gateway-service/internal/interfaces/socketio/handler/directchat/directmessagesend"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
)

// --- fakes for the downstream ports -----------------------------------

type noopResponder struct{}

func (noopResponder) EmitBadRequest(context.Context, string) error         { return nil }
func (noopResponder) EmitInternalError(context.Context, string) error      { return nil }
func (noopResponder) EmitNotFound(context.Context, string) error           { return nil }
func (noopResponder) EmitAccessDenied(context.Context, string) error       { return nil }
func (noopResponder) EmitAccessTokenExpired(context.Context, string) error { return nil }

type okRegister struct{}

func (okRegister) Handle(context.Context, routinguc.RegisterParams) (routing.Session, error) {
	return routing.Session{}, nil
}

type noopDisconnect struct{}

func (noopDisconnect) Handle(string) {}

// fakeStore is the fake message service: AppendBatch costs latency.
type fakeStore struct{ latency time.Duration }

func (fakeStore) LoadBatch(context.Context, string, int64) (port.LoadBatchResult, error) {
	return port.LoadBatchResult{}, errors.New("not used")
}

func (s fakeStore) AppendBatch(_ context.Context, entries []deviceeventstore.AppendEntry) ([]deviceeventstore.AppendedEvent, error) {
	time.Sleep(s.latency)
	out := make([]deviceeventstore.AppendedEvent, len(entries))
	for i, e := range entries {
		out[i] = deviceeventstore.AppendedEvent{DeviceID: e.DeviceID, DeviceSeq: int64(i + 1)}
	}
	return out, nil
}

type fakeBlocks struct{}

func (fakeBlocks) ListBlockedUsers(context.Context, string) (map[string]struct{}, error) {
	return nil, nil
}
func (fakeBlocks) IsBlocked(context.Context, string, string) (bool, error)       { return false, nil }
func (fakeBlocks) IsEitherBlocked(context.Context, string, string) (bool, error) { return false, nil }
func (fakeBlocks) IsEitherBlockedMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, nil
}
func (fakeBlocks) IsBlockedByMany(context.Context, string, []string) (map[string]bool, error) {
	return nil, nil
}

// fakeRouter swallows cross-device routing (receivers are not connected).
type fakeRouter struct{}

func (fakeRouter) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type noopNotification struct{}

func (noopNotification) Process(context.Context, string, string, string, string, string) {}

// --- server ------------------------------------------------------------

// durations is a concurrency-safe sample collector.
type durations struct {
	mu sync.Mutex
	d  []time.Duration
}

func (d *durations) add(v time.Duration) {
	d.mu.Lock()
	d.d = append(d.d, v)
	d.mu.Unlock()
}

func (d *durations) all() []time.Duration {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.d)
}

// timedRegistrar times the listeners another registrar binds.
type timedRegistrar struct {
	handler.Registrar
	times *durations
}

func (r timedRegistrar) Bind(s *socket.Socket) {
	r.Registrar.Bind(s)
	listeners := s.Listeners(r.Event())
	s.RemoveAllListeners(events.EventName(r.Event()))
	for _, l := range listeners {
		_ = s.On(r.Event(), func(args ...any) {
			start := time.Now()
			l(args...)
			r.times.add(time.Since(start))
		})
	}
}

// freshIDs assigns a new id and timestamp per send; the bench has no
// resends.
type freshIDs struct{ ids *uuidinfra.UUIDv7Generator }

func (f freshIDs) Assign(context.Context, string, string) directmessageid.Assigned {
	return directmessageid.Assigned{MessageID: f.ids.NewMessageID(), TimestampMs: time.Now().UnixMilli()}
}

type noopChatState struct{}

func (noopChatState) PublishDelivered(context.Context, messagestate.CursorAck) error   { return nil }
func (noopChatState) PublishSeen(context.Context, messagestate.CursorAck) error        { return nil }
func (noopChatState) PublishMessageNew(context.Context, messagestate.MessageNew) error { return nil }

type readyRegistrar struct{}

func (readyRegistrar) Event() string { return "ready" }
func (readyRegistrar) Bind(s *socket.Socket) {
	_ = s.On("ready", func(...any) { _ = s.Emit("ready") })
}

func startServer(laneCfg *handler.Lanes, latency time.Duration, handlerTimes *durations,
	extra ...func(dispatcher.Dispatcher, socketsession.SocketSessionStore) handler.Registrar) (string, func()) {
	opts := socket.DefaultServerOptions()
	opts.SetTransports(eiotypes.NewSet("websocket"))
	sio := socket.NewServer(nil, opts)

	sessions := socketsession.NewSocketSessionStore()
	ids := uuidinfra.NewV7Generator()
	disp := dispatcher.NewWithSystemClock(fakeRouter{}, localdispatch.New(sio), ids)
	ed := eventdispatcher.NewService(disp)
	persist := directmessagesendpersist.NewService(fakeStore{latency: latency},
		directmessagedelivery.NewService(ed),
		directmessagesendersync.NewService(ed),
	)
	dm := directmessagesend.NewHandler(
		directmessagevalidator.NewService(),
		directmessageresponse.NewService(),
		freshIDs{ids},
		disp,
		fakeBlocks{},
		persist,
		noopNotification{},
		noopChatState{},
		noopResponder{},
		sessions,
	)
	registrars := []handler.Registrar{timedRegistrar{dm, handlerTimes}, readyRegistrar{}}
	for _, mk := range extra {
		registrars = append(registrars, mk(disp, sessions))
	}
	handler.Install(sio, registrars, noopResponder{}, sessions, socketsession.NewSocketAuthValidator(sessions, time.Minute),
		noopDisconnect{}, okRegister{}, time.Minute, nil, false, laneCfg)

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", sio.ServeHandler(nil))
	srv := httptest.NewServer(mux)
	url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	return url, func() {
		sio.Close(nil)
		srv.Close()
	}
}

// --- client ------------------------------------------------------------

type conn struct {
	ws  *websocket.Conn
	wmu sync.Mutex

	ctrl chan string

	chatID, receiverID, receiverDev string

	sentAt   []int64 // unix nanos, indexed by sequence
	closed   atomic.Bool
	acked    atomic.Int64
	lastAck  atomic.Int64
	reorders atomic.Int64
	maxSeq   int64 // read loop only
	latMu    sync.Mutex
	lat      []time.Duration

	// Receipt scenarios only (nil otherwise): DIRECT_MESSAGE_SEEN_ACK echo
	// latency, indexed like sentAt.
	seenSentAt   []int64
	seenLat      []time.Duration
	seenAcked    atomic.Int64
	seenReorders atomic.Int64
	seenMaxSeq   int64 // read loop only
}

func (c *conn) write(f string) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	return c.ws.WriteMessage(websocket.TextMessage, []byte(f))
}

// clientMessageID encodes the sequence number in a valid UUIDv7 string.
func clientMessageID(n int) string { return fmt.Sprintf("01900000-0000-7000-8000-%012d", n) }

const clientIDKey = `"clientMessageId":"`

func (c *conn) send(n int) error {
	return c.write(fmt.Sprintf(`42["%s",{"messageId":"%s","messageType":"text","chatId":"%s","timestamp":1,"receiverUserId":"%s","envelopes":[{"deviceId":"%s","isSenderCompanion":false,"ciphertext":"Y3Q="}]}]`,
		event.DirectMessageSend, clientMessageID(n), c.chatID, c.receiverID, c.receiverDev))
}

const lastSeenKey = `"lastSeenMsgId":"`

func (c *conn) sendSeen(n int) error {
	return c.write(fmt.Sprintf(`42["%s",{"chatId":"%s","senderId":"%s","lastSeenMsgId":"%s"}]`,
		event.DirectMessageSeenAck, c.chatID, c.receiverID, clientMessageID(n)))
}

// recordSeen times a DIRECT_MESSAGE_SEEN_ACK echo; it reports whether f was one.
func (c *conn) recordSeen(f string, now int64) bool {
	if !strings.Contains(f, `"event":"`+event.DirectMessageSeenAck+`"`) {
		return false
	}
	i := strings.Index(f, lastSeenKey)
	if i < 0 || len(f) < i+len(lastSeenKey)+36 {
		return true
	}
	id := f[i+len(lastSeenKey) : i+len(lastSeenKey)+36]
	n, err := strconv.ParseInt(id[24:], 10, 64)
	if err != nil || n < 0 || int(n) >= len(c.seenSentAt) {
		return true
	}
	if n < c.seenMaxSeq {
		c.seenReorders.Add(1)
	} else {
		c.seenMaxSeq = n
	}
	c.latMu.Lock()
	c.seenLat = append(c.seenLat, time.Duration(now-atomic.LoadInt64(&c.seenSentAt[n])))
	c.latMu.Unlock()
	c.seenAcked.Add(1)
	return true
}

func (c *conn) readLoop() {
	defer close(c.ctrl)
	defer c.closed.Store(true)
	c.maxSeq = -1
	for {
		_, msg, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		now := time.Now().UnixNano()
		f := string(msg)
		if f == "2" {
			_ = c.write("3")
			continue
		}
		if strings.Contains(f, event.DirectMessageSendResponse) {
			if i := strings.Index(f, clientIDKey); i >= 0 && len(f) >= i+len(clientIDKey)+36 {
				id := f[i+len(clientIDKey) : i+len(clientIDKey)+36]
				n, err := strconv.ParseInt(id[24:], 10, 64)
				if err == nil && n >= 0 && int(n) < len(c.sentAt) {
					if n < c.maxSeq {
						c.reorders.Add(1)
					} else {
						c.maxSeq = n
					}
					c.latMu.Lock()
					c.lat = append(c.lat, time.Duration(now-atomic.LoadInt64(&c.sentAt[n])))
					c.latMu.Unlock()
					c.acked.Add(1)
					c.lastAck.Store(now)
				}
			}
			continue
		}
		if c.seenSentAt != nil && c.recordSeen(f, now) {
			continue
		}
		select {
		case c.ctrl <- f:
		default:
		}
	}
}

func dial(url string, count int) (*conn, error) { return dialWithSeen(url, count, 0) }

// dialWithSeen also times seenCount DIRECT_MESSAGE_SEEN_ACK echoes.
func dialWithSeen(url string, count, seenCount int) (*conn, error) {
	hdr := http.Header{}
	hdr.Set(socketsession.HeaderUserID, uuid.Must(uuid.NewV7()).String())
	hdr.Set(socketsession.HeaderDeviceID, uuid.Must(uuid.NewV7()).String())
	hdr.Set(socketsession.HeaderUserRole, socketsession.RoleUserWeb)
	hdr.Set(socketsession.HeaderPlatformID, socketsession.PlatformWeb)
	hdr.Set(socketsession.HeaderUserDisplayName, "bench")
	hdr.Set(socketsession.HeaderRealIP, "10.0.0.1")
	hdr.Set(socketsession.HeaderTokenExpireTime, strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))

	for attempt := 0; attempt < 5; attempt++ {
		ws, _, err := websocket.DefaultDialer.Dial(url, hdr)
		if err != nil {
			return nil, err
		}
		c := &conn{
			ws: ws, ctrl: make(chan string, 16), sentAt: make([]int64, count),
			chatID:      strings.Repeat("c", 24),
			receiverID:  uuid.Must(uuid.NewV7()).String(),
			receiverDev: uuid.Must(uuid.NewV7()).String(),
		}
		if seenCount > 0 {
			c.seenSentAt = make([]int64, seenCount)
		}
		go c.readLoop()
		if c.await(func(f string) bool { return strings.HasPrefix(f, "0") }, time.Second) &&
			c.write("40") == nil &&
			c.await(func(f string) bool { return strings.HasPrefix(f, "40") }, time.Second) &&
			c.awaitReady() {
			return c, nil
		}
		_ = ws.Close()
	}
	return nil, fmt.Errorf("handshake failed")
}

func (c *conn) await(match func(string) bool, d time.Duration) bool {
	deadline := time.After(d)
	for {
		select {
		case f, ok := <-c.ctrl:
			if !ok {
				return false
			}
			if match(f) {
				return true
			}
		case <-deadline:
			return false
		}
	}
}

func (c *conn) awaitReady() bool {
	for i := 0; i < 50; i++ {
		if c.write(`42["ready"]`) != nil {
			return false
		}
		if c.await(func(f string) bool { return f == `42["ready"]` }, 100*time.Millisecond) {
			return true
		}
	}
	return false
}

// --- matrix ------------------------------------------------------------

type cell struct {
	sockets int
	latency time.Duration
	rate    int
	lanesOn bool
}

type result struct {
	cell
	sent, acked, overflow, reorders int64
	timeouts, abandoned, peakAband  int64
	abandonLimits, abandonRejects   int64
	peakPaused                      int64
	peakWorkers                     int64
	closedSockets                   int
	sendDur                         time.Duration
	sendRate, throughput            float64
	ack, wait, proc                 [3]time.Duration // p50, p95, p99
	maxDepth                        int64
	idleG, peakG                    int
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	slices.Sort(d)
	return d[int(p*float64(len(d)-1))]
}

func pcts(d []time.Duration) [3]time.Duration {
	return [3]time.Duration{pct(d, 0.50), pct(d, 0.95), pct(d, 0.99)}
}

func runCell(t *testing.T, c cell, dur time.Duration, laneConf lanes.Config) result {
	t.Helper()
	var laneCfg *handler.Lanes
	rec := &lanes.RecordingMetrics{}
	if c.lanesOn {
		laneCfg = &handler.Lanes{
			Table:   lanes.Table{event.DirectMessageSend: lanes.Chat},
			Config:  laneConf,
			Metrics: rec,
		}
	}
	handlerTimes := &durations{}
	url, stop := startServer(laneCfg, c.latency, handlerTimes)
	defer stop()

	count := max(int(float64(c.rate)*dur.Seconds()), 1)
	conns := make([]*conn, c.sockets)
	var wg sync.WaitGroup
	sem := make(chan struct{}, 64)
	var dialErr atomic.Value
	for i := range conns {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			cn, err := dial(url, count)
			if err != nil {
				dialErr.Store(err)
				return
			}
			conns[i] = cn
		}()
	}
	wg.Wait()
	defer func() {
		for _, cn := range conns {
			if cn != nil {
				_ = cn.ws.Close()
			}
		}
	}()
	if err, _ := dialErr.Load().(error); err != nil {
		t.Fatalf("dial: %v", err)
	}

	time.Sleep(200 * time.Millisecond)
	idleG := runtime.NumGoroutine()
	var peakG atomic.Int64
	// Written once per mode (path + ".baseline" / ".lanes") when the
	// goroutine count first exceeds LANES_BENCH_GOROUTINE_DUMP_MIN (50000).
	dump := os.Getenv("LANES_BENCH_GOROUTINE_DUMP")
	if dump != "" {
		dump += map[bool]string{false: ".baseline", true: ".lanes"}[c.lanesOn]
	}
	dumpMin := int64(50000)
	if v, err := strconv.ParseInt(os.Getenv("LANES_BENCH_GOROUTINE_DUMP_MIN"), 10, 64); err == nil {
		dumpMin = v
	}
	// LANES_BENCH_TRACE keeps a flight-recorder execution trace and writes
	// its last seconds once (path + ".baseline.trace" / ".lanes.trace") at
	// the same threshold, to show where short-lived goroutines come from.
	traceOut := os.Getenv("LANES_BENCH_TRACE")
	var fr *trace.FlightRecorder
	if traceOut != "" {
		traceOut += map[bool]string{false: ".baseline.trace", true: ".lanes.trace"}[c.lanesOn]
		fr = trace.NewFlightRecorder(trace.FlightRecorderConfig{MinAge: 2 * time.Second, MaxBytes: 512 << 20})
		if err := fr.Start(); err != nil {
			t.Fatalf("flight recorder: %v", err)
		}
		defer fr.Stop()
	}
	stopSample := make(chan struct{})
	sampled := make(chan struct{})
	go func() {
		defer close(sampled)
		tk := time.NewTicker(5 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				if g := int64(runtime.NumGoroutine()); g > peakG.Load() {
					peakG.Store(g)
					if fr != nil && traceOut != "" && g > dumpMin {
						if f, err := os.Create(traceOut); err == nil {
							_, _ = fr.WriteTo(f)
							_ = f.Close()
						}
						traceOut = ""
					}
					if dump != "" && g > dumpMin {
						if f, err := os.Create(dump); err == nil {
							_ = pprof.Lookup("goroutine").WriteTo(f, 1)
							_ = f.Close()
						}
						dump = ""
					}
				}
			}
		}
	}()

	interval := time.Second / time.Duration(c.rate)
	start := time.Now()
	var sent atomic.Int64
	for _, cn := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			next := start.Add(rand.N(interval))
			for n := 0; n < count; n++ {
				if d := time.Until(next); d > 0 {
					time.Sleep(d)
				}
				atomic.StoreInt64(&cn.sentAt[n], time.Now().UnixNano())
				if cn.send(n) != nil {
					return
				}
				sent.Add(1)
				next = next.Add(interval)
			}
		}()
	}
	wg.Wait()
	sendDur := time.Since(start)

	acked := func() int64 {
		var a int64
		for _, cn := range conns {
			a += cn.acked.Load()
		}
		return a
	}
	drainDeadline := time.Now().Add(c.latency*300 + 10*time.Second)
	for time.Now().Before(drainDeadline) && acked()+rec.Overflows.Load() < sent.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	close(stopSample)
	<-sampled

	r := result{cell: c, sent: sent.Load(), acked: acked(), overflow: rec.Overflows.Load(), timeouts: rec.Timeouts.Load(),
		abandoned: rec.AbandonedAll.Load(), peakAband: rec.PeakAbandoned.Load(), abandonLimits: rec.AbandonLimits.Load(), abandonRejects: rec.AbandonRejects.Load(), peakPaused: rec.PeakPaused.Load(), peakWorkers: rec.PeakWorkers.Load(), sendDur: sendDur,
		maxDepth: rec.MaxQueueDepth.Load(), idleG: idleG, peakG: int(peakG.Load())}
	var lastAck int64
	var lat []time.Duration
	for _, cn := range conns {
		r.reorders += cn.reorders.Load()
		if cn.closed.Load() {
			r.closedSockets++
		}
		lastAck = max(lastAck, cn.lastAck.Load())
		cn.latMu.Lock()
		lat = append(lat, cn.lat...)
		cn.latMu.Unlock()
	}
	r.sendRate = float64(r.sent) / sendDur.Seconds()
	if lastAck > start.UnixNano() {
		r.throughput = float64(r.acked) / time.Duration(lastAck-start.UnixNano()).Seconds()
	}
	r.ack = pcts(lat)
	r.proc = pcts(handlerTimes.all())
	if c.lanesOn {
		waits, _ := rec.Samples()
		r.wait = pcts(waits)
	}
	return r
}

func envList(name, def string) []string {
	v := os.Getenv(name)
	if v == "" {
		v = def
	}
	return strings.Split(v, ",")
}

func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d)/float64(time.Millisecond), 'f', 1, 64)
}

func TestDirectMessageMatrix(t *testing.T) {
	if os.Getenv("LANES_BENCH") != "1" {
		t.Skip("set LANES_BENCH=1 to run the benchmark matrix")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	dur := 3 * time.Second
	if v := os.Getenv("LANES_BENCH_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		dur = d
	}
	eventTimeout := lanes.DefaultEventTimeout
	if v := os.Getenv("LANES_BENCH_EVENT_TIMEOUT"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		eventTimeout = d
	}
	action, ok := lanes.ParseAbandonLimitAction(os.Getenv("LANES_BENCH_ON_ABANDON_LIMIT"))
	if !ok {
		t.Fatalf("LANES_BENCH_ON_ABANDON_LIMIT must be reject or close")
	}
	maxPauseMult := lanes.DefaultMaxPauseMultiplier
	if v := os.Getenv("LANES_BENCH_MAX_PAUSE_MULTIPLIER"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("LANES_BENCH_MAX_PAUSE_MULTIPLIER must be a positive integer")
		}
		maxPauseMult = n
	}
	// Production defaults (config/*.yaml): 64 per lane, default lane 256.
	laneConf := lanes.Config{QueueCapacity: 64, CapacityOverrides: map[lanes.Lane]int{lanes.Default: 256},
		EventTimeout: eventTimeout, AbandonLimitAction: action, MaxPauseMultiplier: maxPauseMult}
	var sockets, rates []int
	var latencies []time.Duration
	for _, s := range envList("LANES_BENCH_SOCKETS", "1,1000") {
		n, _ := strconv.Atoi(s)
		sockets = append(sockets, n)
	}
	for _, s := range envList("LANES_BENCH_RATES", "1,10,50,100,500") {
		n, _ := strconv.Atoi(s)
		rates = append(rates, n)
	}
	for _, s := range envList("LANES_BENCH_LATENCIES", "1ms,10ms,50ms") {
		d, _ := time.ParseDuration(s)
		latencies = append(latencies, d)
	}

	fmt.Printf("\nGOMAXPROCS=%d duration/cell=%s on_abandon_limit=%s event_timeout=%s max_pause=%s (multiplier %d)\n\n",
		runtime.GOMAXPROCS(0), dur, action, eventTimeout, laneConf.MaxPause(), maxPauseMult)
	fmt.Println("| sockets | latency | msg/s/socket | mode | sent | send phase s | sent/s | acked | thrpt/s | ack p50 | ack p95 | ack p99 | wait p50 | wait p99 | handler p50 | handler p99 | max depth | overflow | timeouts | abandoned | abandoned peak | abandon limits reject/close | paused lanes peak | peak lane workers | server-closed sockets | reorders | goroutines idle→peak |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, s := range sockets {
		for _, l := range latencies {
			for _, rate := range rates {
				for _, on := range []bool{false, true} {
					r := runCell(t, cell{sockets: s, latency: l, rate: rate, lanesOn: on}, dur, laneConf)
					mode, wait50, wait99, depth, over, tmo, aband, peakAband, limits, paused, workers := "baseline", "–", "–", "–", "–", "–", "–", "–", "–", "–", "–"
					if on {
						mode = "lanes"
						wait50, wait99 = ms(r.wait[0]), ms(r.wait[2])
						depth, over = strconv.FormatInt(r.maxDepth, 10), strconv.FormatInt(r.overflow, 10)
						tmo = strconv.FormatInt(r.timeouts, 10)
						aband, peakAband = strconv.FormatInt(r.abandoned, 10), strconv.FormatInt(r.peakAband, 10)
						limits = fmt.Sprintf("%d/%d", r.abandonRejects, r.abandonLimits-r.abandonRejects)
						paused = strconv.FormatInt(r.peakPaused, 10)
						workers = strconv.FormatInt(r.peakWorkers, 10)
					}
					fmt.Printf("| %d | %s | %d | %s | %d | %.1f | %.0f | %d | %.0f | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %s | %d | %d | %d→%d |\n",
						s, l, rate, mode, r.sent, r.sendDur.Seconds(), r.sendRate, r.acked, r.throughput,
						ms(r.ack[0]), ms(r.ack[1]), ms(r.ack[2]), wait50, wait99,
						ms(r.proc[0]), ms(r.proc[2]), depth, over, tmo, aband, peakAband, limits, paused, workers, r.closedSockets, r.reorders, r.idleG, r.peakG)
					runtime.GC()
					time.Sleep(300 * time.Millisecond)
				}
			}
		}
	}
}

// --- receipt lane scenarios ----------------------------------------------
//
//	LANES_BENCH=1 go test -run 'TestReceiptLaneScenarios|TestIdleLaneSetHeap' -v ./bench/directmessage/
//
// Optional: LANES_BENCH_RECEIPT_DURATION=5s LANES_BENCH_RECEIPT_RUNS=3.
//
// One socket sends DIRECT_MESSAGE_SEND at the send rate limit (burst 10,
// then 5/s) and, at the same time, DIRECT_MESSAGE_SEEN_ACK at the signal
// rate limit (burst 30, then 20/s; config.qa.yaml:210-215). "before" maps
// the seen ACK to the chat lane as in the previous lane table; "after"
// maps it to the receipt lane. The receipt latency is the time to the
// handler's DIRECT_MESSAGE_SEEN_ACK echo.

// fakeRecorder stands in for the duplicate check and publish: always
// advanced, after latency.
type readReceiptsOn struct{}

func (readReceiptsOn) ReadReceiptsEnabledForBoth(context.Context, string, string) (bool, error) {
	return true, nil
}

type fakeRecorder struct{ latency time.Duration }

func (r fakeRecorder) Record(context.Context, chatstateack.Kind, messagestate.CursorAck) bool {
	time.Sleep(r.latency)
	return true
}

// laneStats adds per-lane wait samples, peak depth and overflows to
// RecordingMetrics.
type laneStats struct {
	*lanes.RecordingMetrics
	mu       sync.Mutex
	waits    map[lanes.Lane][]time.Duration
	depth    map[lanes.Lane]int
	overflow map[lanes.Lane]int
}

func newLaneStats() *laneStats {
	return &laneStats{RecordingMetrics: &lanes.RecordingMetrics{}, waits: map[lanes.Lane][]time.Duration{},
		depth: map[lanes.Lane]int{}, overflow: map[lanes.Lane]int{}}
}

func (m *laneStats) Wait(l lanes.Lane, d time.Duration) {
	m.RecordingMetrics.Wait(l, d)
	m.mu.Lock()
	m.waits[l] = append(m.waits[l], d)
	m.mu.Unlock()
}

func (m *laneStats) QueueDepth(l lanes.Lane, n int) {
	m.RecordingMetrics.QueueDepth(l, n)
	m.mu.Lock()
	m.depth[l] = max(m.depth[l], n)
	m.mu.Unlock()
}

func (m *laneStats) Overflow(l lanes.Lane) {
	m.RecordingMetrics.Overflow(l)
	m.mu.Lock()
	m.overflow[l]++
	m.mu.Unlock()
}

type receiptScenario struct {
	name                     string
	sendLatency, seenLatency time.Duration
}

type receiptResult struct {
	sent, acked, seenSent, seenAcked int64
	sendReorders, seenReorders       int64
	ack, seen                        [3]time.Duration
	chatWait, receiptWait            [3]time.Duration
	chatDepth, receiptDepth          int
	overflow                         int64
	closed                           bool
	idleG, peakG                     int
}

const (
	sendBurst, sendRate = 10, 5
	seenBurst, seenRate = 30, 20
)

func runReceiptScenario(t *testing.T, sc receiptScenario, receiptsInChat bool, dur time.Duration, laneConf lanes.Config) receiptResult {
	t.Helper()
	seenLane := lanes.Receipt
	if receiptsInChat {
		seenLane = lanes.Chat
	}
	stats := newLaneStats()
	laneCfg := &handler.Lanes{
		Table:   lanes.Table{event.DirectMessageSend: lanes.Chat, event.DirectMessageSeenAck: seenLane},
		Config:  laneConf,
		Metrics: stats,
	}
	seenAck := func(d dispatcher.Dispatcher, s socketsession.SocketSessionStore) handler.Registrar {
		return directmessageseenack.NewHandler(directmessageseenackvalidator.NewService(), d,
			fakeRecorder{latency: sc.seenLatency}, readReceiptsOn{}, noopResponder{}, s)
	}
	url, stop := startServer(laneCfg, sc.sendLatency, &durations{}, seenAck)
	defer stop()

	sendCount := sendBurst + int(sendRate*dur.Seconds())
	seenCount := seenBurst + int(seenRate*dur.Seconds())
	cn, err := dialWithSeen(url, sendCount, seenCount)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cn.ws.Close()

	time.Sleep(200 * time.Millisecond)
	idleG := runtime.NumGoroutine()
	var peakG atomic.Int64
	stopSample, sampled := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(sampled)
		tk := time.NewTicker(5 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				peakG.Store(max(peakG.Load(), int64(runtime.NumGoroutine())))
			}
		}
	}()

	start := time.Now()
	var sent, seenSent atomic.Int64
	// paced sends burst at once, then one every 1/rate.
	paced := func(count, burst, rate int, stamp []int64, send func(int) error, n *atomic.Int64) {
		for i := 0; i < count; i++ {
			if i >= burst {
				if d := time.Until(start.Add(time.Duration(i-burst+1) * time.Second / time.Duration(rate))); d > 0 {
					time.Sleep(d)
				}
			}
			atomic.StoreInt64(&stamp[i], time.Now().UnixNano())
			if send(i) != nil {
				return
			}
			n.Add(1)
		}
	}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); paced(sendCount, sendBurst, sendRate, cn.sentAt, cn.send, &sent) }()
	go func() { defer wg.Done(); paced(seenCount, seenBurst, seenRate, cn.seenSentAt, cn.sendSeen, &seenSent) }()
	wg.Wait()

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && !cn.closed.Load() &&
		cn.acked.Load()+cn.seenAcked.Load()+stats.Overflows.Load() < sent.Load()+seenSent.Load() {
		time.Sleep(10 * time.Millisecond)
	}
	close(stopSample)
	<-sampled

	r := receiptResult{sent: sent.Load(), acked: cn.acked.Load(), seenSent: seenSent.Load(), seenAcked: cn.seenAcked.Load(),
		sendReorders: cn.reorders.Load(), seenReorders: cn.seenReorders.Load(), overflow: stats.Overflows.Load(),
		closed: cn.closed.Load(), idleG: idleG, peakG: int(peakG.Load())}
	cn.latMu.Lock()
	r.ack, r.seen = pcts(slices.Clone(cn.lat)), pcts(slices.Clone(cn.seenLat))
	cn.latMu.Unlock()
	stats.mu.Lock()
	r.chatWait, r.receiptWait = pcts(stats.waits[lanes.Chat]), pcts(stats.waits[lanes.Receipt])
	r.chatDepth, r.receiptDepth = stats.depth[lanes.Chat], stats.depth[lanes.Receipt]
	stats.mu.Unlock()
	return r
}

func TestReceiptLaneScenarios(t *testing.T) {
	if os.Getenv("LANES_BENCH") != "1" {
		t.Skip("set LANES_BENCH=1 to run the receipt lane scenarios")
	}
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	dur := 5 * time.Second
	if v := os.Getenv("LANES_BENCH_RECEIPT_DURATION"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			t.Fatal(err)
		}
		dur = d
	}
	runs := 3
	if v := os.Getenv("LANES_BENCH_RECEIPT_RUNS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			t.Fatalf("LANES_BENCH_RECEIPT_RUNS must be a positive integer")
		}
		runs = n
	}
	// Production defaults (config/*.yaml): 64 per lane, default lane 256.
	laneConf := lanes.Config{QueueCapacity: 64, CapacityOverrides: map[lanes.Lane]int{lanes.Default: 256},
		EventTimeout: lanes.DefaultEventTimeout, MaxPauseMultiplier: lanes.DefaultMaxPauseMultiplier}
	scenarios := []receiptScenario{
		{name: "A", sendLatency: 10 * time.Millisecond, seenLatency: 10 * time.Millisecond},
		{name: "A", sendLatency: 50 * time.Millisecond, seenLatency: 50 * time.Millisecond},
		{name: "B", sendLatency: 50 * time.Millisecond, seenLatency: time.Millisecond},
	}

	fmt.Printf("\nGOMAXPROCS=%d duration/run=%s sends burst %d then %d/s, seen ACKs burst %d then %d/s, one socket\n\n",
		runtime.GOMAXPROCS(0), dur, sendBurst, sendRate, seenBurst, seenRate)
	fmt.Println("| scenario | send latency | receipt latency | run | seen ACK lane | sends sent/acked | send ACK p50 | p95 | p99 | receipts sent/echoed | receipt p50 | p95 | p99 | chat wait p50 | p99 | receipt wait p50 | p99 | max depth chat/receipt | overflow | reorders send/receipt | closed | goroutines idle→peak |")
	fmt.Println("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|")
	for _, sc := range scenarios {
		for run := 1; run <= runs; run++ {
			for _, inChat := range []bool{true, false} {
				r := runReceiptScenario(t, sc, inChat, dur, laneConf)
				mode, rw50, rw99 := "receipt (after)", ms(r.receiptWait[0]), ms(r.receiptWait[2])
				if inChat {
					mode, rw50, rw99 = "chat (before)", "–", "–"
				}
				fmt.Printf("| %s | %s | %s | %d | %s | %d/%d | %s | %s | %s | %d/%d | %s | %s | %s | %s | %s | %s | %s | %d/%d | %d | %d/%d | %v | %d→%d |\n",
					sc.name, sc.sendLatency, sc.seenLatency, run, mode, r.sent, r.acked,
					ms(r.ack[0]), ms(r.ack[1]), ms(r.ack[2]), r.seenSent, r.seenAcked,
					ms(r.seen[0]), ms(r.seen[1]), ms(r.seen[2]),
					ms(r.chatWait[0]), ms(r.chatWait[2]), rw50, rw99,
					r.chatDepth, r.receiptDepth, r.overflow, r.sendReorders, r.seenReorders, r.closed, r.idleG, r.peakG)
				runtime.GC()
				time.Sleep(300 * time.Millisecond)
			}
		}
	}
}

// TestIdleLaneSetHeap measures the heap of idle lane Sets (no events ever
// queued), the per-socket cost of lanes on a connected but quiet socket.
func TestIdleLaneSetHeap(t *testing.T) {
	if os.Getenv("LANES_BENCH") != "1" {
		t.Skip("set LANES_BENCH=1 to measure idle lane heap")
	}
	const n = 100_000
	cfg := lanes.Config{QueueCapacity: 64, CapacityOverrides: map[lanes.Lane]int{lanes.Default: 256},
		EventTimeout: lanes.DefaultEventTimeout}
	sets := make([]*lanes.Set, n)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	g0 := runtime.NumGoroutine()
	for i := range sets {
		sets[i] = lanes.NewSet(context.Background(), cfg, lanes.Options{})
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	g1 := runtime.NumGoroutine()
	heap := after.HeapAlloc - before.HeapAlloc
	fmt.Printf("lanes per set=%d idle sets=%d heap=%.1f MB per socket=%d B goroutines %d→%d\n",
		len(lanes.All()), n, float64(heap)/1e6, heap/n, g0, g1)
	for _, s := range sets {
		s.Close()
	}
}
