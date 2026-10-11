package resolver

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

type fixedClock struct{ t time.Time }

func (c *fixedClock) Now() time.Time { return c.t }

type lookupReg struct {
	mu      sync.Mutex
	lookups int
	byUser  map[routing.UserID][]routing.Session
	err     error
}

func (r *lookupReg) LookupByUsers(_ context.Context, users []routing.UserID) (map[routing.UserID][]routing.Session, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.lookups++
	if r.err != nil {
		return nil, r.err
	}
	out := make(map[routing.UserID][]routing.Session, len(users))
	for _, u := range users {
		out[u] = r.byUser[u]
	}
	return out, nil
}

func (r *lookupReg) Register(context.Context, routing.Session, time.Duration) (bool, error) {
	return true, nil
}
func (r *lookupReg) Deregister(context.Context, routing.Session) (bool, error) {
	return true, nil
}
func (r *lookupReg) SessionsOfNode(context.Context, routing.NodeID) ([]routing.Session, error) {
	return nil, nil
}
func (r *lookupReg) Reap(context.Context, routing.Session, routing.Epoch) (bool, error) {
	return true, nil
}
func (r *lookupReg) RegisterBatch(context.Context, []routing.Session, time.Duration) []port.RegisterResult {
	return nil
}
func (r *lookupReg) ReapBatch(context.Context, []routing.Session) []port.ReapResult     { return nil }
func (r *lookupReg) RefreshTTL(context.Context, []routing.Session, time.Duration) error { return nil }
func (r *lookupReg) HealthCheck(context.Context) error                                  { return nil }

func mustSession(t *testing.T, user, device, socket string) routing.Session {
	t.Helper()
	s, err := routing.NewSession(
		routing.UserID(user), routing.DeviceID(device), routing.SocketID(socket),
		routing.NodeID("nodeA"), 1, time.Unix(0, 0), nil,
	)
	require.NoError(t, err)
	return s
}

func TestResolve_DeviceTargetRefetchesStaleUserCache(t *testing.T) {
	mobile := mustSession(t, "U1", "mobile1", "sock-mobile")
	web := mustSession(t, "U1", "web1", "sock-web")
	clk := &fixedClock{t: time.Unix(100, 0)}
	reg := &lookupReg{byUser: map[routing.UserID][]routing.Session{
		"U1": {mobile},
	}}
	r := New(reg, clk, port.NoopMetrics{}, 4, 2*time.Second, 64)

	// Warm the cache with mobile-only (typical: traffic before the web
	// device connected).
	_, err := r.Resolve(context.Background(), routing.OutboundMessage{
		MessageID:  "m1",
		Recipients: []routing.Recipient{{UserID: "U1"}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, reg.lookups)

	// Web registers in the registry while the cache is still fresh.
	reg.mu.Lock()
	reg.byUser["U1"] = []routing.Session{mobile, web}
	reg.mu.Unlock()

	res, err := r.Resolve(context.Background(), routing.OutboundMessage{
		MessageID: "m2",
		Recipients: []routing.Recipient{{
			UserID:   "U1",
			DeviceID: "web1",
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, 2, reg.lookups, "stale device miss must refetch, not trust the user cache")
	assert.Empty(t, res.Misses)
	assert.Equal(t, 1, res.Table.Len())
	_, ok := res.Identity["sock-web"]
	assert.True(t, ok)
}

func TestResolve_DeviceTargetStillOfflineAfterRefetch(t *testing.T) {
	mobile := mustSession(t, "U1", "mobile1", "sock-mobile")
	clk := &fixedClock{t: time.Unix(100, 0)}
	reg := &lookupReg{byUser: map[routing.UserID][]routing.Session{
		"U1": {mobile},
	}}
	r := New(reg, clk, port.NoopMetrics{}, 4, 2*time.Second, 64)

	_, err := r.Resolve(context.Background(), routing.OutboundMessage{
		MessageID:  "m1",
		Recipients: []routing.Recipient{{UserID: "U1"}},
	})
	require.NoError(t, err)

	res, err := r.Resolve(context.Background(), routing.OutboundMessage{
		MessageID: "m2",
		Recipients: []routing.Recipient{{
			UserID:   "U1",
			DeviceID: "web1",
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, 2, reg.lookups)
	require.Len(t, res.Misses, 1)
	assert.Equal(t, routing.MissNoConnection, res.Misses[0].Reason)
	assert.Equal(t, 0, res.Table.Len())
}

func TestResolve_FreshLookupDoesNotDoubleFetchOnDeviceMiss(t *testing.T) {
	mobile := mustSession(t, "U1", "mobile1", "sock-mobile")
	clk := &fixedClock{t: time.Unix(100, 0)}
	reg := &lookupReg{byUser: map[routing.UserID][]routing.Session{
		"U1": {mobile},
	}}
	r := New(reg, clk, port.NoopMetrics{}, 4, 2*time.Second, 64)

	res, err := r.Resolve(context.Background(), routing.OutboundMessage{
		MessageID: "m1",
		Recipients: []routing.Recipient{{
			UserID:   "U1",
			DeviceID: "web1",
		}},
	})
	require.NoError(t, err)
	assert.Equal(t, 1, reg.lookups, "cold lookup is already fresh; do not refetch")
	require.Len(t, res.Misses, 1)
	assert.Equal(t, routing.MissNoConnection, res.Misses[0].Reason)
}
