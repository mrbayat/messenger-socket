package dragonfly

import (
	"context"
	"strconv"
	"testing"
	"time"
)

// BenchmarkLookupByUsers measures one registry lookup for N users with two
// live sessions each, on miniredis behind a hook that adds rtt to every
// round trip made on the lookup's ctx. "dead" adds one expired member per
// user, re-added before every iteration. trips/op counts the round trips
// the caller waits for.
func BenchmarkLookupByUsers(b *testing.B) {
	for _, rtt := range []time.Duration{0, 200 * time.Microsecond} {
		for _, n := range []int{1, 10, 100, 500} {
			for _, dead := range []bool{false, true} {
				name := "rtt=" + rtt.String() + "/users=" + strconv.Itoa(n) + "/" + map[bool]string{false: "live", true: "dead"}[dead]
				b.Run(name, func(b *testing.B) { benchLookup(b, rtt, n, dead) })
			}
		}
	}
}

func benchLookup(b *testing.B, rtt time.Duration, n int, dead bool) {
	st := newTestStore(b, rtt)
	r := newRegistry(b, st)
	users := usersN(n)
	seedLive(b, r, users, 2)
	ctx := traced(context.Background())

	b.ReportAllocs()
	b.ResetTimer()
	st.hook.trips.Store(0)
	for i := 0; i < b.N; i++ {
		if dead {
			b.StopTimer()
			addDeadMembers(b, st, users)
			b.StartTimer()
		}
		got, err := r.LookupByUsers(ctx, users)
		if err != nil || len(got) != n {
			b.Fatalf("lookup: got %d users, err=%v", len(got), err)
		}
	}
	b.ReportMetric(float64(st.hook.trips.Load())/float64(b.N), "trips/op")
}
