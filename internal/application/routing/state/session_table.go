// Package state holds a node's authoritative in-memory table of the sessions
// it owns. This is the source of truth for re-assertion (after a registry or
// transport disruption) and for the batched TTL refresh — the Dragonfly
// registry is a derived, soft-state index of these tables. Safe for
// concurrent use.
package state

import (
	"sync"

	"socket-gateway-service/internal/domain/routing"
)

// SessionTable maps SocketID -> Session for the local node. Sharded to keep
// lock contention low at 100k+ sessions per node.
type SessionTable struct {
	shards []*tableShard
	mask   uint32
}

type tableShard struct {
	mu sync.RWMutex
	m  map[routing.SocketID]routing.Session
}

// NewSessionTable builds a table with shardCount power-of-two shards
// (rounded up). shardCount <= 0 defaults to 64.
func NewSessionTable(shardCount int) *SessionTable {
	n := 1
	if shardCount <= 0 {
		shardCount = 64
	}
	for n < shardCount {
		n <<= 1
	}
	t := &SessionTable{shards: make([]*tableShard, n), mask: uint32(n - 1)}
	for i := range t.shards {
		t.shards[i] = &tableShard{m: make(map[routing.SocketID]routing.Session)}
	}
	return t
}

func (t *SessionTable) shardFor(s routing.SocketID) *tableShard {
	return t.shards[routing.ShardFor(s, len(t.shards))&int(t.mask)]
}

// Put inserts or replaces a session (e.g. on register / re-assert).
func (t *SessionTable) Put(s routing.Session) {
	sh := t.shardFor(s.SocketID)
	sh.mu.Lock()
	sh.m[s.SocketID] = s
	sh.mu.Unlock()
}

// Update replaces the session stored under id with fn(current), atomically
// with respect to Put/Remove. It does nothing and returns false when id is
// absent or fn declines; fn runs under the shard lock and must not block.
func (t *SessionTable) Update(id routing.SocketID, fn func(routing.Session) (routing.Session, bool)) (routing.Session, bool) {
	sh := t.shardFor(id)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	cur, ok := sh.m[id]
	if !ok {
		return routing.Session{}, false
	}
	next, ok := fn(cur)
	if !ok {
		return routing.Session{}, false
	}
	sh.m[id] = next
	return next, true
}

// ForEachChunk calls fn with copies of the sessions in chunks of size (the
// last may be smaller), copying one shard at a time so memory stays bounded
// by one shard plus one chunk rather than a full snapshot. No lock is held
// while fn runs, and the slice is reused after fn returns. fn returning
// false stops the walk. Sessions added or removed during the walk may or
// may not be visited.
func (t *SessionTable) ForEachChunk(size int, fn func([]routing.Session) bool) {
	size = max(size, 1)
	var buf []routing.Session
	for _, sh := range t.shards {
		sh.mu.RLock()
		for _, s := range sh.m {
			buf = append(buf, s)
		}
		sh.mu.RUnlock()
		lo := 0
		for ; len(buf)-lo >= size; lo += size {
			if !fn(buf[lo : lo+size]) {
				return
			}
		}
		buf = append(buf[:0], buf[lo:]...)
	}
	if len(buf) > 0 {
		fn(buf)
	}
}

// Remove deletes and returns a session by socket id.
func (t *SessionTable) Remove(id routing.SocketID) (routing.Session, bool) {
	sh := t.shardFor(id)
	sh.mu.Lock()
	s, ok := sh.m[id]
	if ok {
		delete(sh.m, id)
	}
	sh.mu.Unlock()
	return s, ok
}

// Get returns a session by socket id.
func (t *SessionTable) Get(id routing.SocketID) (routing.Session, bool) {
	sh := t.shardFor(id)
	sh.mu.RLock()
	s, ok := sh.m[id]
	sh.mu.RUnlock()
	return s, ok
}

// Len is the number of local sessions.
func (t *SessionTable) Len() int {
	n := 0
	for _, sh := range t.shards {
		sh.mu.RLock()
		n += len(sh.m)
		sh.mu.RUnlock()
	}
	return n
}

// Snapshot copies all local sessions (used by the TTL flusher and re-assert).
// Copying under per-shard locks avoids holding a global lock across I/O.
func (t *SessionTable) Snapshot() []routing.Session {
	out := make([]routing.Session, 0, t.Len())
	for _, sh := range t.shards {
		sh.mu.RLock()
		for _, s := range sh.m {
			out = append(out, s)
		}
		sh.mu.RUnlock()
	}
	return out
}
