package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	eiotypes "github.com/zishang520/engine.io/v2/types"
	"github.com/zishang520/socket.io/v2/socket"

	routinguc "socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/ratelimit"
	"socket-gateway-service/internal/domain/routing"
)

// These tests run the real zishang520/socket.io server behind Install
// and talk to it over a raw Engine.IO v4 websocket. An unrecovered panic
// on any library goroutine would crash the test binary, so a passing
// test is itself the proof the process survived.

const testWait = 3 * time.Second

// --- fakes ---------------------------------------------------------

type recordingResponder struct {
	mu            sync.Mutex
	internal      []string
	notFound      atomic.Int64
	panicNotFound atomic.Bool
}

func (r *recordingResponder) EmitInternalError(_ context.Context, sid string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.internal = append(r.internal, sid)
	return nil
}

func (r *recordingResponder) EmitNotFound(context.Context, string) error {
	r.notFound.Add(1)
	if r.panicNotFound.Load() {
		panic("not-found responder exploded")
	}
	return nil
}

func (r *recordingResponder) EmitBadRequest(context.Context, string) error         { return nil }
func (r *recordingResponder) EmitAccessDenied(context.Context, string) error       { return nil }
func (r *recordingResponder) EmitAccessTokenExpired(context.Context, string) error { return nil }

func (r *recordingResponder) internalErrors() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.internal...)
}

type panickyAuth struct {
	inner     socketsession.SocketAuthValidator
	panicOnce atomic.Bool
	deny      atomic.Bool
}

func (a *panickyAuth) Validate(ctx context.Context, sid string) (socketsession.UserSessionData, socketsession.AuthValidationResult) {
	if a.panicOnce.CompareAndSwap(true, false) {
		panic("auth validator exploded")
	}
	if a.deny.Load() {
		return socketsession.UserSessionData{}, socketsession.AuthDenied
	}
	return a.inner.Validate(ctx, sid)
}

type panickyLimiter struct{}

// harnessLimited holds extra event names the harness limiter denies.
var harnessLimited sync.Map

func (panickyLimiter) Allow(_ context.Context, event, _, _ string) ratelimit.Decision {
	if _, ok := harnessLimited.Load(event); ok {
		return ratelimit.Deny(ratelimit.LimitedByUser, 0, 2*time.Second)
	}
	switch event {
	case "boom-limiter":
		panic("rate limiter exploded")
	case "limited":
		return ratelimit.Deny(ratelimit.LimitedByUser, 0, 2*time.Second)
	}
	return ratelimit.Decision{Allowed: true}
}

type okRegister struct{}

func (okRegister) Handle(context.Context, routinguc.RegisterParams) (routing.Session, error) {
	return routing.Session{}, nil
}

type countingDisconnect struct{ n *atomic.Int64 }

func (d countingDisconnect) Handle(string) { d.n.Add(1) }

// funcRegistrar binds fn as the event's listener, like the handlers do.
type funcRegistrar struct {
	event string
	bind  func(s *socket.Socket)
}

func (r funcRegistrar) Event() string         { return r.event }
func (r funcRegistrar) Bind(s *socket.Socket) { r.bind(s) }

func listener(event string, fn func(s *socket.Socket, args []any)) funcRegistrar {
	return funcRegistrar{event: event, bind: func(s *socket.Socket) {
		_ = s.On(event, func(args ...any) { fn(s, args) })
	}}
}

// --- harness -------------------------------------------------------

type harness struct {
	url         string
	responder   *recordingResponder
	auth        *panickyAuth
	handled     atomic.Int64
	disconnects atomic.Int64
}

// harnessLanes is passed to Install by newHarness; nil runs the library's
// original dispatch.
var harnessLanes *Lanes

func newHarness(t *testing.T, extra ...Registrar) *harness {
	t.Helper()
	h := &harness{responder: &recordingResponder{}}

	store := socketsession.NewSocketSessionStore()
	h.auth = &panickyAuth{inner: socketsession.NewSocketAuthValidator(store, time.Minute)}

	registrars := []Registrar{
		listener("ok", func(s *socket.Socket, _ []any) { _ = s.Emit("pong", "ok") }),
		// Unwrapped, like HEARTBEAT / CHAT_JOIN before the fix.
		listener("boom", func(*socket.Socket, []any) { panic("handler exploded") }),
		// Unwrapped handler discarding its use-case error (`_ = ...`).
		listener("soft-fail", func(s *socket.Socket, _ []any) {
			_ = errors.New("use case failed")
			h.handled.Add(1)
		}),
		// Handlers that already use WithErrorRecovery.
		wrapped("wrapped-error", h.responder, func() error { return errors.New("infra down") }),
		wrapped("wrapped-boom", h.responder, func() error { panic("wrapped handler exploded") }),
	}
	registrars = append(registrars, extra...)
	// Bound last: once it answers, the connection callback has bound
	// the auth/rate-limit middlewares and every registrar above. The
	// library acks CONNECT before running that callback, so early
	// events can otherwise be dropped.
	registrars = append(registrars, listener("ready", func(s *socket.Socket, _ []any) { _ = s.Emit("ready") }))

	opts := socket.DefaultServerOptions()
	opts.SetTransports(eiotypes.NewSet("websocket"))
	io := socket.NewServer(nil, opts)
	Install(io, registrars, h.responder, store, h.auth, countingDisconnect{&h.disconnects}, okRegister{}, time.Minute, panickyLimiter{}, false, harnessLanes)

	mux := http.NewServeMux()
	mux.Handle("/socket.io/", io.ServeHandler(nil))
	srv := httptest.NewServer(mux)
	t.Cleanup(func() {
		io.Close(nil)
		srv.Close()
	})
	h.url = "ws" + strings.TrimPrefix(srv.URL, "http") + "/socket.io/?EIO=4&transport=websocket"
	return h
}

func wrapped(event string, responder *recordingResponder, fn func() error) funcRegistrar {
	return funcRegistrar{event: event, bind: func(s *socket.Socket) {
		sid := string(s.Id())
		guarded := WithErrorRecovery(func(context.Context, string, []any) error { return fn() }, responder, event)
		_ = s.On(event, func(args ...any) { _ = guarded(context.Background(), sid, args) })
	}}
}

type client struct {
	t      *testing.T
	conn   *websocket.Conn
	sid    string
	frames chan string
	wmu    sync.Mutex
}

func (h *harness) connect(t *testing.T) *client {
	t.Helper()
	c := h.handshake(t)
	c.awaitReady()
	return c
}

// handshake joins the default namespace. engine.io writes the open frame
// before socket.io attaches its data listener, so an early "40" can be
// dropped; redial when no ack arrives.
func (h *harness) handshake(t *testing.T) *client {
	t.Helper()
	for attempt := 0; attempt < 5; attempt++ {
		c := h.dial(t)
		c.write("40")
		timeout := time.After(time.Second)
	wait:
		for {
			select {
			case f, ok := <-c.frames:
				if !ok {
					break wait
				}
				if strings.HasPrefix(f, "40") {
					var ack struct {
						SID string `json:"sid"`
					}
					require.NoError(t, json.Unmarshal([]byte(strings.TrimPrefix(f, "40")), &ack))
					c.sid = ack.SID
					return c
				}
			case <-timeout:
				break wait
			}
		}
		_ = c.conn.Close()
	}
	t.Fatal("namespace connect was never acknowledged")
	return nil
}

func (c *client) awaitReady() {
	c.t.Helper()
	deadline := time.Now().Add(testWait)
	for time.Now().Before(deadline) {
		c.emit("ready")
		retry := time.After(50 * time.Millisecond)
	wait:
		for {
			select {
			case f, ok := <-c.frames:
				if !ok {
					c.t.Fatal("connection closed before ready")
				}
				if f == `42["ready"]` {
					return
				}
			case <-retry:
				break wait
			}
		}
	}
	c.t.Fatal("socket never became ready")
}

func (h *harness) dial(t *testing.T) *client {
	t.Helper()
	hdr := http.Header{}
	hdr.Set(socketsession.HeaderUserID, uuid.Must(uuid.NewV7()).String())
	hdr.Set(socketsession.HeaderDeviceID, uuid.NewString())
	hdr.Set(socketsession.HeaderUserRole, socketsession.RoleUserWeb)
	hdr.Set(socketsession.HeaderPlatformID, socketsession.PlatformWeb)
	hdr.Set(socketsession.HeaderUserDisplayName, "tester")
	hdr.Set(socketsession.HeaderRealIP, "10.0.0.1")
	hdr.Set(socketsession.HeaderTokenExpireTime, strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))

	conn, _, err := websocket.DefaultDialer.Dial(h.url, hdr)
	require.NoError(t, err)
	c := &client{t: t, conn: conn, frames: make(chan string, 64)}
	t.Cleanup(func() { _ = conn.Close() })
	go c.readLoop()
	c.expect("engine.io open", func(f string) bool { return strings.HasPrefix(f, "0") })
	return c
}

func (c *client) readLoop() {
	defer close(c.frames)
	for {
		_, msg, err := c.conn.ReadMessage()
		if err != nil {
			return
		}
		f := string(msg)
		if f == "2" { // Engine.IO ping
			c.write("3")
			continue
		}
		c.frames <- f
	}
}

func (c *client) write(f string) {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	require.NoError(c.t, c.conn.WriteMessage(websocket.TextMessage, []byte(f)))
}

func (c *client) emit(event string) { c.write(`42["` + event + `",{}]`) }

func (c *client) expect(what string, match func(string) bool) string {
	c.t.Helper()
	deadline := time.After(testWait)
	var seen []string
	for {
		select {
		case f, ok := <-c.frames:
			if !ok {
				c.t.Fatalf("connection closed while waiting for %s; seen %q", what, seen)
			}
			if match(f) {
				return f
			}
			seen = append(seen, f)
		case <-deadline:
			c.t.Fatalf("timed out waiting for %s; seen %q", what, seen)
		}
	}
}

// expectClosed waits for a Socket.IO disconnect ("41") or socket close.
func (c *client) expectClosed() {
	c.t.Helper()
	deadline := time.After(testWait)
	for {
		select {
		case f, ok := <-c.frames:
			if !ok || f == "41" || f == "1" {
				return
			}
		case <-deadline:
			c.t.Fatal("socket was not disconnected")
		}
	}
}

func isPong(f string) bool { return f == `42["pong","ok"]` }

func (c *client) ping() {
	c.t.Helper()
	c.emit("ok")
	c.expect("pong", isPong)
}

// --- tests ---------------------------------------------------------

func TestPanicInUnwrappedHandler_OnlyThatSocketGetsInternalError(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)
	b := h.connect(t)

	a.emit("boom")
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors())

	// Process alive; both sockets (including the panicking one) keep working.
	b.ping()
	a.ping()
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors(), "other socket received no error")
}

func TestPanicInWrappedHandler_SingleInternalError(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)

	a.emit("wrapped-boom")
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)
	assert.Never(t, func() bool { return len(h.responder.internalErrors()) > 1 }, 200*time.Millisecond, 10*time.Millisecond,
		"inner recovery handles it; the central guard adds no second emit")
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors())
	a.ping()
}

func TestHandlerErrors_KeepTheirContract(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)

	// Wrapped handler returning an error → exactly one INTERNAL_SERVER_ERROR.
	a.emit("wrapped-error")
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)

	// Unwrapped handler discarding its error → still no error emitted.
	a.emit("soft-fail")
	require.Eventually(t, func() bool { return h.handled.Load() == 1 }, testWait, 10*time.Millisecond)
	assert.Never(t, func() bool { return len(h.responder.internalErrors()) > 1 }, 200*time.Millisecond, 10*time.Millisecond)
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors())
	a.ping()
}

func TestSuccessfulHandler_Unchanged(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)

	a.ping()
	a.ping()
	assert.Never(t, func() bool { return len(h.responder.internalErrors()) > 0 }, 100*time.Millisecond, 10*time.Millisecond)
}

func TestPanicInAuthMiddleware_EventBlockedSocketSurvives(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)
	b := h.connect(t)

	h.auth.panicOnce.Store(true)
	a.emit("ok")
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors())

	a.ping()
	b.ping()
}

func TestPanicInRateLimitMiddleware_IsRecovered(t *testing.T) {
	h := newHarness(t, listener("boom-limiter", func(s *socket.Socket, _ []any) { _ = s.Emit("pong", "ok") }))
	a := h.connect(t)
	b := h.connect(t)

	a.emit("boom-limiter")
	require.Eventually(t, func() bool { return len(h.responder.internalErrors()) == 1 }, testWait, 10*time.Millisecond)
	assert.Equal(t, []string{a.sid}, h.responder.internalErrors())

	a.ping()
	b.ping()
}

func TestPanicInOnAny_LoggedAndSocketSurvives(t *testing.T) {
	h := newHarness(t)
	a := h.connect(t)

	h.responder.panicNotFound.Store(true)
	// OnAny is installed after the registrars; resend until it ran (and panicked).
	require.Eventually(t, func() bool {
		a.emit("no-such-event")
		return h.responder.notFound.Load() >= 1
	}, testWait, 50*time.Millisecond)
	a.ping()
	assert.Never(t, func() bool { return len(h.responder.internalErrors()) > 0 }, 100*time.Millisecond, 10*time.Millisecond,
		"OnAny panic is logged only")
}

func TestPanicInConnectionCallback_DropsOnlyThatSocket(t *testing.T) {
	var binds atomic.Int64
	h := newHarness(t, funcRegistrar{event: "explode-on-bind", bind: func(*socket.Socket) {
		if binds.Add(1) == 1 {
			panic("bind exploded")
		}
	}})

	first := h.handshake(t)
	first.expectClosed()

	second := h.connect(t)
	second.ping()
}
