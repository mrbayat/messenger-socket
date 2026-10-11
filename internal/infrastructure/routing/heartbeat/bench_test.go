package heartbeat

import (
	"context"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/application/routing/state"
	"socket-gateway-service/internal/application/routing/usecase"
	"socket-gateway-service/internal/domain/routing"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/routing/dragonfly"
	"socket-gateway-service/internal/infrastructure/routing/epoch"
	"socket-gateway-service/internal/infrastructure/routing/identity"
)

// The benchmarks run reassert and reap against miniredis behind a hook that
// counts the round trips made on a traced ctx and sleeps rtt on each one.
// Seeding and other untraced traffic is neither counted nor delayed.

type benchTracedKey struct{}

func benchTraced(ctx context.Context) context.Context {
	return context.WithValue(ctx, benchTracedKey{}, true)
}

type benchHook struct {
	rtt   time.Duration
	trips atomic.Int64
}

func (h *benchHook) DialHook(next goredis.DialHook) goredis.DialHook { return next }

func (h *benchHook) ProcessHook(next goredis.ProcessHook) goredis.ProcessHook {
	return func(ctx context.Context, cmd goredis.Cmder) error {
		if !benchSetup(cmd) {
			h.trip(ctx)
		}
		return next(ctx, cmd)
	}
}

func (h *benchHook) ProcessPipelineHook(next goredis.ProcessPipelineHook) goredis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []goredis.Cmder) error {
		if len(cmds) > 0 && !benchSetup(cmds[0]) {
			h.trip(ctx)
		}
		return next(ctx, cmds)
	}
}

func benchSetup(cmd goredis.Cmder) bool {
	switch cmd.Name() {
	case "hello", "client", "auth", "select":
		return true
	}
	return false
}

func (h *benchHook) trip(ctx context.Context) {
	if ctx.Value(benchTracedKey{}) == nil {
		return
	}
	h.trips.Add(1)
	if h.rtt > 0 {
		time.Sleep(h.rtt)
	}
}

type benchEnv struct {
	inner *goredis.Client
	hook  *benchHook
	reg   *dragonfly.Registry
	lease *dragonfly.LeaseStore
}

func newBenchEnv(b *testing.B, rtt time.Duration) *benchEnv {
	b.Helper()
	mr := miniredis.RunT(b)
	inner := goredis.NewClient(&goredis.Options{Addr: mr.Addr(), PoolSize: 32})
	hook := &benchHook{rtt: rtt}
	inner.AddHook(hook)
	cache := cacheredis.Wrap(inner)
	reg := dragonfly.NewRegistry(cache, benchLog{})
	b.Cleanup(func() {
		reg.Close()
		_ = inner.Close()
	})
	return &benchEnv{inner: inner, hook: hook, reg: reg, lease: dragonfly.NewLeaseStore(cache, time.Now, time.Hour)}
}

type benchLog struct{}

func (benchLog) Info(string, ...any)  {}
func (benchLog) Warn(string, ...any)  {}
func (benchLog) Error(string, ...any) {}

func benchSessions(b *testing.B, n int, node routing.NodeID) []routing.Session {
	b.Helper()
	out := make([]routing.Session, n)
	for i := range out {
		u := "u" + strconv.Itoa(i)
		s, err := routing.NewSession(routing.UserID(u), "d0", routing.SocketID(u+"-s0"), node, 1, time.Unix(1_700_000_000, 0), nil)
		if err != nil {
			b.Fatal(err)
		}
		out[i] = s
	}
	return out
}

// seedDeadNode writes the registry state a crashed node leaves behind and
// marks it reap-eligible: no lease, in node:registry, candidate long ago.
func seedDeadNode(b *testing.B, e *benchEnv, node routing.NodeID, sessions []routing.Session) {
	b.Helper()
	ctx := context.Background()
	for lo := 0; lo < len(sessions); lo += 1000 {
		pipe := e.inner.Pipeline()
		for _, s := range sessions[lo:min(lo+1000, len(sessions))] {
			rec := `{"userId":"` + string(s.UserID) + `","deviceId":"` + string(s.DeviceID) +
				`","socketId":"` + string(s.SocketID) + `","nodeId":"` + string(node) +
				`","epoch":1,"connectedAt":1700000000,"lastHeartbeatAt":1700000000}`
			pipe.Set(ctx, "reg:sess:"+string(s.SocketID), rec, time.Hour)
			pipe.SAdd(ctx, "reg:user:"+string(s.UserID), string(s.SocketID))
			pipe.HSet(ctx, "reg:node:"+string(node), string(s.SocketID), string(s.UserID)+"|"+string(s.DeviceID)+"|1")
		}
		if _, err := pipe.Exec(ctx); err != nil {
			b.Fatal(err)
		}
	}
	pipe := e.inner.Pipeline()
	pipe.SAdd(ctx, "node:registry", string(node))
	pipe.Set(ctx, "reap:candidate:"+string(node), strconv.FormatInt(time.Now().Add(-time.Hour).Unix(), 10), time.Hour)
	pipe.Del(ctx, "reap:lock:"+string(node))
	if _, err := pipe.Exec(ctx); err != nil {
		b.Fatal(err)
	}
}

var benchSizes = []int{100, 10_000, 50_000}
var benchRTTs = []time.Duration{0, 200 * time.Microsecond}

// BenchmarkReapDeadNode reaps one dead node holding n sessions.
func BenchmarkReapDeadNode(b *testing.B) {
	for _, rtt := range benchRTTs {
		for _, n := range benchSizes {
			b.Run("rtt="+rtt.String()+"/sessions="+strconv.Itoa(n), func(b *testing.B) {
				e := newBenchEnv(b, rtt)
				sessions := benchSessions(b, n, "dead")
				uc := usecase.NewReapDeadNodes(e.lease, e.reg, port.NoopMetrics{}, benchLog{}, time.Second, 20*time.Second)
				ctx := benchTraced(context.Background())
				b.ReportAllocs()
				b.ResetTimer()
				var reaped int
				e.hook.trips.Store(0)
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					trips := e.hook.trips.Load()
					seedDeadNode(b, e, "dead", sessions)
					e.hook.trips.Store(trips)
					b.StartTimer()
					got, err := uc.Run(ctx)
					if err != nil {
						b.Fatal(err)
					}
					reaped += got
				}
				b.ReportMetric(float64(e.hook.trips.Load())/float64(b.N), "trips/op")
				b.ReportMetric(float64(reaped)/float64(b.N), "reaped/op")
			})
		}
	}
}

// BenchmarkReassertAll re-asserts n local sessions after a lease lapse.
func BenchmarkReassertAll(b *testing.B) {
	for _, rtt := range benchRTTs {
		for _, n := range benchSizes {
			b.Run("rtt="+rtt.String()+"/sessions="+strconv.Itoa(n), func(b *testing.B) {
				e := newBenchEnv(b, rtt)
				id, err := identity.New("node-a", 1)
				if err != nil {
					b.Fatal(err)
				}
				table := state.NewSessionTable(0)
				for _, s := range benchSessions(b, n, "node-a") {
					table.Put(s)
				}
				reaper := usecase.NewReapDeadNodes(e.lease, e.reg, port.NoopMetrics{}, benchLog{}, time.Second, 20*time.Second)
				m := NewManager(id, e.lease, e.reg, epoch.NewAllocator(64), table, reaper, port.NoopMetrics{}, benchLog{}, Config{
					LeaseTTL: 15 * time.Second, LeaseRenew: 5 * time.Second, ConnTTL: time.Minute,
					ConnRefresh: 5 * time.Second, ReapScan: 10 * time.Second,
				})
				ctx := benchTraced(context.Background())
				b.ReportAllocs()
				b.ResetTimer()
				e.hook.trips.Store(0)
				for i := 0; i < b.N; i++ {
					m.reassertAll(ctx)
				}
				b.ReportMetric(float64(e.hook.trips.Load())/float64(b.N), "trips/op")
				b.ReportMetric(float64(n), "sessions/op")
			})
		}
	}
}
