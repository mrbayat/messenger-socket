// Package resolver implements port.ConnectionResolver: a short-TTL, local
// (per-node) cache in front of the Connection Registry. TTL-only — there is
// NO invalidation of any kind (no broadcast, no targeted), so nothing here
// fans out to other nodes.
//
// A user-level cache hit that does not contain a device-targeted recipient
// is NOT treated as "device offline". The cache is populated with whatever
// sessions existed at fetch time (e.g. mobile only). A web device that
// registered a moment later would otherwise miss until TTL expiry — which
// is exactly the bootstrap accept race (notifyWebDevice via RouteToDevice
// while the web socket is still alive and heartbeating locally). Device
// narrowing that matches zero cached sessions refetches that user from the
// registry before reporting MissNoConnection.
package resolver

import (
	"context"
	"sync"
	"time"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// Resolver resolves recipients to a RoutingTable.
type Resolver struct {
	registry port.ConnectionRegistry
	clock    port.Clock
	metrics  port.Metrics
	shards   int
	ttl      time.Duration
	maxSize  int

	mu    sync.Mutex
	cache map[routing.UserID]cacheEntry
}

type cacheEntry struct {
	sessions  []routing.Session
	fetchedAt time.Time
}

// New wires the resolver.
func New(registry port.ConnectionRegistry, clock port.Clock, metrics port.Metrics, shards int, ttl time.Duration, maxSize int) *Resolver {
	return &Resolver{
		registry: registry, clock: clock, metrics: metrics,
		shards: shards, ttl: ttl, maxSize: maxSize,
		cache: make(map[routing.UserID]cacheEntry),
	}
}

var _ port.ConnectionResolver = (*Resolver)(nil)

// Resolve implements port.ConnectionResolver.
func (r *Resolver) Resolve(ctx context.Context, m routing.OutboundMessage) (port.ResolveResult, error) {
	now := r.clock.Now()

	// Determine the distinct users needed and which are cache-cold.
	want := make([]routing.UserID, 0, len(m.Recipients))
	seen := make(map[routing.UserID]struct{})
	for _, rcpt := range m.Recipients {
		if _, ok := seen[rcpt.UserID]; ok {
			continue
		}
		seen[rcpt.UserID] = struct{}{}
		want = append(want, rcpt.UserID)
	}

	byUser := make(map[routing.UserID][]routing.Session, len(want))
	cached := make(map[routing.UserID]struct{}, len(want))
	var cold []routing.UserID
	for _, u := range want {
		if s, ok := r.getFresh(u, now); ok {
			r.metrics.ObserveCacheHit(true)
			byUser[u] = s
			cached[u] = struct{}{}
		} else {
			r.metrics.ObserveCacheHit(false)
			cold = append(cold, u)
		}
	}

	if err := r.fetchInto(ctx, cold, byUser, now); err != nil {
		// Degrade: report RegistryUnavailable for the cold recipients;
		// cached users still route below in a partial result.
		res := port.ResolveResult{Identity: map[routing.SocketID]routing.Recipient{}}
		for _, rcpt := range m.Recipients {
			if _, isCold := indexOf(cold, rcpt.UserID); isCold {
				res.Misses = append(res.Misses, routing.DeliveryMiss{
					MessageID: m.MessageID, UserID: rcpt.UserID, DeviceID: rcpt.DeviceID,
					Reason: routing.MissRegistryUnavailable, ObservedAt: now, TraceID: m.TraceID,
				})
			}
		}
		return res, err
	}

	// Device-targeted recipients that miss in a *cached* user snapshot may
	// just be absent from a stale entry. Refetch those users once before
	// declaring MissNoConnection. Users fetched in this Resolve are already
	// fresh — a miss there is a real offline device.
	var staleDevice []routing.UserID
	seenStale := make(map[routing.UserID]struct{})
	for _, rcpt := range m.Recipients {
		if !rcpt.TargetsDevice() {
			continue
		}
		if _, fromCache := cached[rcpt.UserID]; !fromCache {
			continue
		}
		if deviceIn(byUser[rcpt.UserID], rcpt.DeviceID) {
			continue
		}
		if _, dup := seenStale[rcpt.UserID]; dup {
			continue
		}
		seenStale[rcpt.UserID] = struct{}{}
		staleDevice = append(staleDevice, rcpt.UserID)
		delete(cached, rcpt.UserID)
		r.metrics.ObserveCacheHit(false)
	}
	if err := r.fetchInto(ctx, staleDevice, byUser, now); err != nil {
		res := port.ResolveResult{Identity: map[routing.SocketID]routing.Recipient{}}
		for _, rcpt := range m.Recipients {
			if _, hit := seenStale[rcpt.UserID]; hit {
				res.Misses = append(res.Misses, routing.DeliveryMiss{
					MessageID: m.MessageID, UserID: rcpt.UserID, DeviceID: rcpt.DeviceID,
					Reason: routing.MissRegistryUnavailable, ObservedAt: now, TraceID: m.TraceID,
				})
			}
		}
		return res, err
	}

	// Build the target set per recipient (applying device narrowing) and the
	// identity map, and detect NoConnection misses.
	identity := make(map[routing.SocketID]routing.Recipient)
	var targets []routing.Session
	var misses []routing.DeliveryMiss
	for _, rcpt := range m.Recipients {
		sessions := byUser[rcpt.UserID]
		matched := 0
		for _, s := range sessions {
			if rcpt.TargetsDevice() && s.DeviceID != rcpt.DeviceID {
				continue
			}
			targets = append(targets, s)
			identity[s.SocketID] = routing.Recipient{UserID: s.UserID, DeviceID: s.DeviceID}
			matched++
		}
		if matched == 0 {
			misses = append(misses, routing.DeliveryMiss{
				MessageID: m.MessageID, UserID: rcpt.UserID, DeviceID: rcpt.DeviceID,
				Reason: routing.MissNoConnection, ObservedAt: now, TraceID: m.TraceID,
			})
		}
	}

	return port.ResolveResult{
		Table:    routing.BuildRoutingTable(targets, r.shards),
		Identity: identity,
		Misses:   misses,
	}, nil
}

// fetchInto loads users from the registry, writes them into the local cache,
// and updates byUser. Empty users is a no-op.
func (r *Resolver) fetchInto(ctx context.Context, users []routing.UserID, byUser map[routing.UserID][]routing.Session, now time.Time) error {
	if len(users) == 0 {
		return nil
	}
	start := r.clock.Now()
	fetched, err := r.registry.LookupByUsers(ctx, users)
	r.metrics.ObserveRegistryLookupLatency(r.clock.Now().Sub(start))
	if err != nil {
		return err
	}
	for _, u := range users {
		s := fetched[u] // nil for offline users
		r.put(u, s, now)
		byUser[u] = s
	}
	return nil
}

func deviceIn(sessions []routing.Session, device routing.DeviceID) bool {
	for _, s := range sessions {
		if s.DeviceID == device {
			return true
		}
	}
	return false
}

func (r *Resolver) getFresh(u routing.UserID, now time.Time) ([]routing.Session, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.cache[u]
	if !ok || now.Sub(e.fetchedAt) > r.ttl {
		return nil, false
	}
	return e.sessions, true
}

func (r *Resolver) put(u routing.UserID, s []routing.Session, now time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.cache) >= r.maxSize {
		// Soft cap: drop one arbitrary entry (TTL bounds staleness anyway).
		for k := range r.cache {
			delete(r.cache, k)
			break
		}
	}
	r.cache[u] = cacheEntry{sessions: s, fetchedAt: now}
}

func indexOf(s []routing.UserID, u routing.UserID) (int, bool) {
	for i, x := range s {
		if x == u {
			return i, true
		}
	}
	return 0, false
}
