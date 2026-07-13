// Package epoch provides the node-local, per-session monotonic epoch
// allocator. Because a SocketID is owned by exactly one node, a node-local
// counter is authoritative and strictly increasing per session — no Dragonfly
// op per connect. Re-assert calls Next again to bump the epoch.
package epoch

import (
	"sync"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// Allocator implements port.EpochAllocator with a sharded counter map.
type Allocator struct {
	shards []*allocShard
}

type allocShard struct {
	mu sync.Mutex
	m  map[routing.SocketID]uint64
}

// NewAllocator builds an allocator with n (power-of-two, rounded up) shards.
func NewAllocator(n int) *Allocator {
	size := 1
	if n <= 0 {
		n = 64
	}
	for size < n {
		size <<= 1
	}
	a := &Allocator{shards: make([]*allocShard, size)}
	for i := range a.shards {
		a.shards[i] = &allocShard{m: make(map[routing.SocketID]uint64)}
	}
	return a
}

func (a *Allocator) shardFor(s routing.SocketID) *allocShard {
	return a.shards[routing.ShardFor(s, len(a.shards))]
}

// Next returns the next strictly-increasing epoch for the socket (>= 1).
func (a *Allocator) Next(s routing.SocketID) routing.Epoch {
	sh := a.shardFor(s)
	sh.mu.Lock()
	sh.m[s]++
	e := sh.m[s]
	sh.mu.Unlock()
	return routing.Epoch(e)
}

// Forget releases a socket's counter on disconnect (bounds memory).
func (a *Allocator) Forget(s routing.SocketID) {
	sh := a.shardFor(s)
	sh.mu.Lock()
	delete(sh.m, s)
	sh.mu.Unlock()
}

var _ port.EpochAllocator = (*Allocator)(nil)
