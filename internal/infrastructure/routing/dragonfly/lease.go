package dragonfly

import (
	"context"
	"fmt"
	"strconv"
	"time"

	appport "socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// LeaseStore implements port.NodeLeaseStore. The reap-grace is enforced via a
// per-node "candidate" marker holding the first-observed-absent timestamp:
// a node is only reap-eligible once it has been continuously lease-absent for
// >= grace.
type LeaseStore struct {
	cache        appport.Cache
	now          func() time.Time
	candidateTTL time.Duration
}

// NewLeaseStore wires the store. candidateTTL should exceed grace plus a few
// scan intervals so the absence timestamp survives until reaping.
func NewLeaseStore(cache appport.Cache, now func() time.Time, candidateTTL time.Duration) *LeaseStore {
	if now == nil {
		now = time.Now
	}
	return &LeaseStore{cache: cache, now: now, candidateTTL: candidateTTL}
}

var _ port.NodeLeaseStore = (*LeaseStore)(nil)

// RenewLease resets the lease and ensures registry membership.
func (s *LeaseStore) RenewLease(ctx context.Context, node routing.NodeID, ttl time.Duration) error {
	val := []byte(strconv.FormatInt(s.now().Unix(), 10))
	if err := s.cache.Set(ctx, leaseKey(node), val, ttl); err != nil {
		return fmt.Errorf("dragonfly lease renew: %w", err)
	}
	if err := s.cache.SAdd(ctx, nodeRegistryKey, string(node)); err != nil {
		return fmt.Errorf("dragonfly lease register-member: %w", err)
	}
	// A live node clears any stale candidacy of its own id.
	_ = s.cache.Delete(ctx, candidateKey(node))
	return nil
}

// Deregister clears lease + membership + candidacy on graceful shutdown.
func (s *LeaseStore) Deregister(ctx context.Context, node routing.NodeID) error {
	_ = s.cache.Delete(ctx, leaseKey(node))
	_ = s.cache.Delete(ctx, candidateKey(node))
	if err := s.cache.SRem(ctx, nodeRegistryKey, string(node)); err != nil {
		return fmt.Errorf("dragonfly lease deregister: %w", err)
	}
	return nil
}

// CandidateDeadNodes returns nodes continuously lease-absent for >= grace.
func (s *LeaseStore) CandidateDeadNodes(ctx context.Context, grace time.Duration) ([]routing.NodeID, error) {
	members, err := s.cache.SMembers(ctx, nodeRegistryKey)
	if err != nil {
		return nil, fmt.Errorf("dragonfly candidates: smembers: %w", err)
	}
	now := s.now().Unix()
	var out []routing.NodeID
	for _, m := range members {
		node := routing.NodeID(m)
		alive, err := s.cache.Exists(ctx, leaseKey(node))
		if err != nil {
			continue
		}
		if alive {
			_ = s.cache.Delete(ctx, candidateKey(node)) // reset candidacy on recovery
			continue
		}
		// Lease absent: record/read the first-observed-absent timestamp.
		created, err := s.cache.SetNX(ctx, candidateKey(node), []byte(strconv.FormatInt(now, 10)), s.candidateTTL)
		if err != nil {
			continue
		}
		if created {
			continue // first observation this window; must wait out the grace
		}
		tsB, found, err := s.cache.Get(ctx, candidateKey(node))
		if err != nil || !found {
			continue
		}
		firstAbsent, err := strconv.ParseInt(string(tsB), 10, 64)
		if err != nil {
			continue
		}
		if now-firstAbsent >= int64(grace.Seconds()) {
			out = append(out, node)
		}
	}
	return out, nil
}

// LeaseAlive reports whether the node's lease currently exists.
func (s *LeaseStore) LeaseAlive(ctx context.Context, node routing.NodeID) (bool, error) {
	return s.cache.Exists(ctx, leaseKey(node))
}

// AcquireReapLock takes the single-reaper lock for a node.
func (s *LeaseStore) AcquireReapLock(ctx context.Context, node routing.NodeID, ttl time.Duration) (bool, error) {
	return s.cache.SetNX(ctx, reapLockKey(node), []byte("1"), ttl)
}

// FinalizeReap clears membership + reaper markers.
func (s *LeaseStore) FinalizeReap(ctx context.Context, node routing.NodeID) error {
	_ = s.cache.Delete(ctx, candidateKey(node))
	_ = s.cache.Delete(ctx, reapLockKey(node))
	if err := s.cache.SRem(ctx, nodeRegistryKey, string(node)); err != nil {
		return fmt.Errorf("dragonfly finalize reap: %w", err)
	}
	return nil
}
