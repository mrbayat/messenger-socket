package dragonfly

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/routing"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
)

type tracedKey struct{}

// traced marks ctx so the hook counts (and delays) its round trips.
// Commands issued on any other ctx — seeding, the background pruner —
// are neither counted nor delayed.
func traced(ctx context.Context) context.Context {
	return context.WithValue(ctx, tracedKey{}, true)
}

// rttHook counts network round trips on traced contexts and adds a fixed
// delay to each one to stand in for the network. A pipeline is one round
// trip.
type rttHook struct {
	rtt   time.Duration
	trips atomic.Int64
}

func (h *rttHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (h *rttHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if !isConnSetup(cmd) {
			h.trip(ctx)
		}
		return next(ctx, cmd)
	}
}

func (h *rttHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		if len(cmds) > 0 && !isConnSetup(cmds[0]) {
			h.trip(ctx)
		}
		return next(ctx, cmds)
	}
}

// isConnSetup reports the handshake go-redis sends when it dials a pooled
// connection; it is not part of the operation being measured.
func isConnSetup(cmd goredis.Cmder) bool {
	switch cmd.Name() {
	case "hello", "client", "auth", "select":
		return true
	}
	return false
}

func (h *rttHook) trip(ctx context.Context) {
	if ctx.Value(tracedKey{}) == nil {
		return
	}
	h.trips.Add(1)
	if h.rtt > 0 {
		time.Sleep(h.rtt)
	}
}

type testStore struct {
	mr    *miniredis.Miniredis
	cache *cacheredis.Client
	hook  *rttHook
}

func newTestStore(tb testing.TB, rtt time.Duration) *testStore {
	tb.Helper()
	mr := miniredis.RunT(tb)
	inner := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), PoolSize: 32})
	hook := &rttHook{rtt: rtt}
	inner.AddHook(hook)
	tb.Cleanup(func() { _ = inner.Close() })
	return &testStore{mr: mr, cache: cacheredis.Wrap(inner), hook: hook}
}

func userID(i int) routing.UserID { return routing.UserID("u" + strconv.Itoa(i)) }

func socketID(u routing.UserID, j int) routing.SocketID {
	return routing.SocketID(string(u) + "-s" + strconv.Itoa(j))
}

// seedLive registers perUser live sessions for each user.
func seedLive(tb testing.TB, r *Registry, users []routing.UserID, perUser int) {
	tb.Helper()
	for _, u := range users {
		for j := 0; j < perUser; j++ {
			s, err := routing.NewSession(u, routing.DeviceID("d"+strconv.Itoa(j)), socketID(u, j),
				"node-a", 1, time.Unix(1_700_000_000, 0), nil)
			require.NoError(tb, err)
			won, err := r.Register(context.Background(), s, time.Hour)
			require.NoError(tb, err)
			require.True(tb, won)
		}
	}
}

// addDeadMembers adds a reg:user member with no reg:sess record for each
// user — what a session whose key expired leaves behind.
func addDeadMembers(tb testing.TB, st *testStore, users []routing.UserID) []routing.SocketID {
	tb.Helper()
	dead := make([]routing.SocketID, len(users))
	for i, u := range users {
		dead[i] = routing.SocketID(string(u) + "-dead")
		_, err := st.mr.SAdd(userKey(u), string(dead[i]))
		require.NoError(tb, err)
	}
	return dead
}

func usersN(n int) []routing.UserID {
	out := make([]routing.UserID, n)
	for i := range out {
		out[i] = userID(i)
	}
	return out
}

func newRegistry(tb testing.TB, st *testStore) *Registry {
	tb.Helper()
	return newRegistryCfg(tb, st, &recLogger{}, defaultPruneConfig)
}

func newRegistryCfg(tb testing.TB, st *testStore, log *recLogger, cfg pruneConfig) *Registry {
	tb.Helper()
	r := newRegistryWith(st.cache, log, cfg)
	tb.Cleanup(r.Close)
	return r
}

// recLogger records Warn messages.
type recLogger struct {
	mu    sync.Mutex
	warns []string
}

func (*recLogger) Info(string, ...any)  {}
func (*recLogger) Error(string, ...any) {}
func (l *recLogger) Warn(msg string, _ ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.warns = append(l.warns, msg)
}

func (l *recLogger) warned() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.warns...)
}
