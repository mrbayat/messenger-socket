// Package dedup provides the edge idempotency gate used by the local
// dispatcher: a bounded, TTL'd set of recently-delivered (messageId|socketId)
// keys so a duplicate publish never double-emits to a client.
package dedup

import (
	"sync"
	"time"

	"socket-gateway-service/internal/application/routing/usecase"
)

// TTLSet is a sharded, size-bounded set with per-entry expiry. Seen(key)
// returns whether the key was already present within its TTL, and records it
// otherwise. A lazy sweep on insert bounds memory even without a background
// goroutine.
type TTLSet struct {
	shards    []*dedupShard
	ttl       time.Duration
	maxPerShd int
	now       func() time.Time
}

type dedupShard struct {
	mu sync.Mutex
	m  map[string]int64 // key -> expiry unixnano
}

// NewTTLSet builds the set. maxEntries is the global soft cap (split across
// shards); ttl is the retention window.
func NewTTLSet(maxEntries int, ttl time.Duration, now func() time.Time) *TTLSet {
	if now == nil {
		now = time.Now
	}
	const shardCount = 64
	if maxEntries < shardCount {
		maxEntries = shardCount
	}
	s := &TTLSet{
		shards:    make([]*dedupShard, shardCount),
		ttl:       ttl,
		maxPerShd: maxEntries / shardCount,
		now:       now,
	}
	for i := range s.shards {
		s.shards[i] = &dedupShard{m: make(map[string]int64)}
	}
	return s
}

func (s *TTLSet) shardFor(key string) *dedupShard {
	// FNV-1a inline to avoid an allocation.
	var h uint32 = 2166136261
	for i := 0; i < len(key); i++ {
		h ^= uint32(key[i])
		h *= 16777619
	}
	return s.shards[h%uint32(len(s.shards))]
}

// Seen reports whether key was already recorded within its TTL; otherwise it
// records key and returns false.
func (s *TTLSet) Seen(key string) bool {
	sh := s.shardFor(key)
	now := s.now().UnixNano()
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if exp, ok := sh.m[key]; ok && exp > now {
		return true
	}
	// Not present (or expired). Bound size: if at cap, drop expired then, if
	// still full, evict arbitrarily (a rare over-cap eviction only risks a
	// re-emit, which is acceptable at-most-once semantics).
	if len(sh.m) >= s.maxPerShd {
		for k, exp := range sh.m {
			if exp <= now {
				delete(sh.m, k)
			}
		}
		if len(sh.m) >= s.maxPerShd {
			for k := range sh.m { // evict one
				delete(sh.m, k)
				break
			}
		}
	}
	sh.m[key] = now + s.ttl.Nanoseconds()
	return false
}

var _ usecase.Deduper = (*TTLSet)(nil)
