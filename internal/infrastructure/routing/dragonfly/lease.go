package dragonfly

import (
	"context"
	"crypto/rand"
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
	// incarnation is this process's lease value. RenewLease reports a
	// lapse when the stored value is anything else, so a lease left by an
	// earlier process with the same node id never counts as continuity.
	incarnation string
}

// NewLeaseStore wires the store. candidateTTL should exceed grace plus a few
// scan intervals so the absence timestamp survives until reaping.
func NewLeaseStore(cache appport.Cache, now func() time.Time, candidateTTL time.Duration) *LeaseStore {
	if now == nil {
		now = time.Now
	}
	return &LeaseStore{cache: cache, now: now, candidateTTL: candidateTTL, incarnation: rand.Text()}
}

var _ port.NodeLeaseStore = (*LeaseStore)(nil)

// RenewLease atomically resets the lease, ensures registry membership and
// clears this node's candidacy (renew_lease.lua). continuous is false when
// the lease was missing or held another incarnation's value.
func (s *LeaseStore) RenewLease(ctx context.Context, node routing.NodeID, ttl time.Duration) (bool, error) {
	res, err := s.cache.Eval(ctx, renewLeaseScript,
		[]string{leaseKey(node), nodeRegistryKey, candidateKey(node)},
		[]any{s.incarnation, strconv.FormatInt(millis(ttl), 10), string(node)})
	if err != nil {
		return false, fmt.Errorf("dragonfly lease renew: %w", err)
	}
	return res == 1, nil
}

func millis(d time.Duration) int64 { return max(d.Milliseconds(), 1) }

// Deregister runs deregister_node.lua: it deletes only this incarnation's
// lease, and drops membership + candidacy only when the node hash is empty.
func (s *LeaseStore) Deregister(ctx context.Context, node routing.NodeID) error {
	if _, err := s.cache.Eval(ctx, deregisterNodeScript,
		[]string{leaseKey(node), candidateKey(node), nodeRegistryKey, nodeKey(node)},
		[]any{s.incarnation, string(node)}); err != nil {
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

// AcquireReapLock takes the single-reaper lock for a node under a fresh
// random token.
func (s *LeaseStore) AcquireReapLock(ctx context.Context, node routing.NodeID, ttl time.Duration) (string, bool, error) {
	token := rand.Text()
	ok, err := s.cache.SetNX(ctx, reapLockKey(node), []byte(token), ttl)
	if err != nil || !ok {
		return "", false, err
	}
	return token, true, nil
}

// RenewReapLock extends the lock only while token owns it (compare-and-expire).
func (s *LeaseStore) RenewReapLock(ctx context.Context, node routing.NodeID, token string, ttl time.Duration) (bool, error) {
	res, err := s.cache.Eval(ctx, renewLockScript, []string{reapLockKey(node)},
		[]any{token, strconv.FormatInt(millis(ttl), 10)})
	if err != nil {
		return false, fmt.Errorf("dragonfly renew reap lock: %w", err)
	}
	return res == 1, nil
}

// ReleaseReapLock deletes the lock only while token owns it (compare-and-delete).
func (s *LeaseStore) ReleaseReapLock(ctx context.Context, node routing.NodeID, token string) (bool, error) {
	res, err := s.cache.Eval(ctx, releaseLockScript, []string{reapLockKey(node)}, []any{token})
	if err != nil {
		return false, fmt.Errorf("dragonfly release reap lock: %w", err)
	}
	return res == 1, nil
}

// FinalizeReap runs finalize_reap.lua: membership, candidacy and the lock
// are removed only if the node hash is empty, the lease is absent and token
// still owns the lock; otherwise nothing changes.
func (s *LeaseStore) FinalizeReap(ctx context.Context, node routing.NodeID, token string) (port.FinalizeOutcome, error) {
	res, err := s.cache.Eval(ctx, finalizeReapScript,
		[]string{nodeKey(node), leaseKey(node), reapLockKey(node), candidateKey(node), nodeRegistryKey},
		[]any{token, string(node)})
	if err != nil {
		return 0, fmt.Errorf("dragonfly finalize reap: %w", err)
	}
	switch res {
	case 1:
		return port.FinalizeDone, nil
	case 2:
		return port.FinalizeNodeNotEmpty, nil
	case 3:
		return port.FinalizeLeaseAlive, nil
	case 4:
		return port.FinalizeLockLost, nil
	}
	return 0, fmt.Errorf("dragonfly finalize reap: unexpected script result %d", res)
}
