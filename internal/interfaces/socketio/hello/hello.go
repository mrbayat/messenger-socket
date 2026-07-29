// Package hello implements the permanent connect-time authentication
// hook. Authentication is performed by the upstream APISIX gateway,
// which verifies the JWT access token and injects the verified claims
// as handshake headers. This hook consumes those headers, validates
// them, builds the in-memory session, stores it for the connection's
// lifetime, and registers the session with the directed-routing
// Connection Registry (replacing the old Socket.IO room joins).
//
// This service does NOT validate JWTs — it trusts the gateway-injected
// headers and only checks that they are present and well-formed.
//
// On every new socket connection (OnConnect):
//
//  1. Build + validate the session from the handshake headers.
//  2. Any failure → disconnect the socket silently.
//  3. On success → store the session and RegisterConnection. Stale
//     registration closes the socket. Soft registry failures keep the
//     socket connected and schedule a bounded background retry
//     (exponential backoff, outer bound = registerRetryBudget, typically
//     ConnTTL) that re-calls Register until success, disconnect, or
//     budget exhaustion — so a transient registry blip at connect does
//     not leave the session permanently invisible to routing.
//
// No event is emitted to the client after a successful connect.
package hello

import (
	"context"
	"errors"
	"github.com/matfagroup/otelkit/logkit"
	"log/slog"
	"net/http"
	"time"

	"github.com/zishang520/socket.io/v2/socket"

	routinguc "socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/routing"
)

// ConnectionRegistrar is the narrow port hello needs from directed
// routing. *routinguc.RegisterConnection satisfies it; tests inject a
// fake. The frozen RegisterConnection.Handle shape is unchanged — retries
// re-invoke Handle.
type ConnectionRegistrar interface {
	Handle(ctx context.Context, p routinguc.RegisterParams) (routing.Session, error)
}

// retry hooks (overridable in tests to avoid wall-clock waits).
var (
	retrySleep = time.Sleep
	retryNow   = time.Now
)

const (
	retryInitialBackoff = 100 * time.Millisecond
	retryMaxBackoff     = 5 * time.Second
)

// OnConnect runs the connect-time authentication for a freshly
// connected socket.
//
// registerRetryBudget is the outer wall-clock bound for soft-fail
// background re-register (pass RoutingConfig.ConnTTL — beyond that the
// session would be considered stale by the registry TTL backstop anyway).
func OnConnect(
	ctx context.Context,
	s *socket.Socket,
	store socketsession.SocketSessionStore,
	register ConnectionRegistrar,
	registerRetryBudget time.Duration,
) {
	socketID := string(s.Id())

	hs := s.Handshake()
	if hs == nil {
		s.Disconnect(true)
		return
	}

	session, ok := socketsession.BuildSessionFromHeaders(http.Header(hs.Headers), time.Now())
	if !ok {
		s.Disconnect(true)
		return
	}

	result := storeAndRegister(ctx, store, register, socketID, session, registerRetryBudget, func() {
		s.Disconnect(true)
	})
	if result == connectStale {
		s.Disconnect(true)
	}
}

// connectResult is the outcome of storeAndRegister for tests / OnConnect.
type connectResult int

const (
	connectOK connectResult = iota
	connectStale
	connectSoftFail
)

// storeAndRegister is the post-auth half of OnConnect: session store +
// Register. Soft failure schedules retryRegister in the background.
//
// There is deliberately no RoomJoiner call here — directed routing
// replaced UserPersonal/UserDevice/DeviceRoom joins.
func storeAndRegister(
	ctx context.Context,
	store socketsession.SocketSessionStore,
	register ConnectionRegistrar,
	socketID string,
	session socketsession.UserSessionData,
	registerRetryBudget time.Duration,
	onStaleDuringRetry func(),
) connectResult {
	store.Set(socketID, session)

	params := routinguc.RegisterParams{
		UserID:   routing.UserID(session.UserID),
		DeviceID: routing.DeviceID(session.DeviceID),
		SocketID: routing.SocketID(socketID),
	}

	_, err := register.Handle(ctx, params)
	if errors.Is(err, routinguc.ErrStaleRegistration) {
		store.Delete(socketID)
		return connectStale
	}
	if err != nil {
		logkit.Error(ctx, "hello: routing register soft-failed; scheduling bounded retry", err,
			logkit.UserID(session.UserID),
			slog.String("socket_id", socketID), slog.String("device_id", session.DeviceID),
			slog.String("retry_budget", registerRetryBudget.String()),
			logkit.Component("hello"))
		// Capture hooks on this goroutine before go — tests may restore
		// package vars immediately after storeAndRegister returns.
		sleep := retrySleep
		now := retryNow
		go retryRegister(context.Background(), store, register, params, registerRetryBudget, onStaleDuringRetry, sleep, now)
		return connectSoftFail
	}
	return connectOK
}

// retryRegister re-invokes RegisterConnection.Handle with exponential
// backoff until success, the socket session is gone (disconnect), a
// stale registration, or registerRetryBudget elapses.
func retryRegister(
	ctx context.Context,
	store socketsession.SocketSessionStore,
	register ConnectionRegistrar,
	params routinguc.RegisterParams,
	budget time.Duration,
	onStale func(),
	sleep func(time.Duration),
	now func() time.Time,
) {
	if sleep == nil {
		sleep = time.Sleep
	}
	if now == nil {
		now = time.Now
	}
	if budget <= 0 {
		budget = 60 * time.Second
	}
	deadline := now().Add(budget)
	backoff := retryInitialBackoff
	socketID := string(params.SocketID)

	for now().Before(deadline) {
		if _, ok := store.Get(socketID); !ok {
			slog.InfoContext(ctx, "hello: register retry aborted (socket disconnected)",
				slog.String("socket_id", socketID),
				logkit.Component("hello"))
			return
		}

		sleep(backoff)

		if _, ok := store.Get(socketID); !ok {
			slog.InfoContext(ctx, "hello: register retry aborted (socket disconnected)",
				slog.String("socket_id", socketID),
				logkit.Component("hello"))
			return
		}
		if !now().Before(deadline) {
			break
		}

		_, err := register.Handle(ctx, params)
		if err == nil {
			slog.InfoContext(ctx, "hello: register retry succeeded",
				slog.String("socket_id", socketID),
				logkit.UserID(params.UserID.String()),
				logkit.Component("hello"))
			return
		}
		if errors.Is(err, routinguc.ErrStaleRegistration) {
			store.Delete(socketID)
			slog.WarnContext(ctx, "hello: register retry saw stale registration; closing",
				slog.String("socket_id", socketID),
				logkit.Component("hello"))
			if onStale != nil {
				onStale()
			}
			return
		}
		logkit.Error(ctx, "hello: register retry still failing", err,
			slog.String("socket_id", socketID),
			slog.String("next_backoff", backoff.String()),
			logkit.Component("hello"))
		if backoff < retryMaxBackoff {
			backoff *= 2
			if backoff > retryMaxBackoff {
				backoff = retryMaxBackoff
			}
		}
	}
	slog.WarnContext(ctx, "hello: register retry budget exhausted; session may stay invisible until reconnect",
		slog.String("socket_id", socketID),
		slog.String("budget", budget.String()),
		logkit.Component("hello"))
}
