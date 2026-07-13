package routing

import (
	"hash/fnv"
	"slices"
)

// RoutingTarget is one resolved destination socket: which node owns it, its
// socket id, and the inbox shard it maps to. Shard is derived from SocketID
// so a socket's messages always traverse the same shard (per-socket FIFO).
type RoutingTarget struct {
	NodeID   NodeID
	SocketID SocketID
	Shard    int
}

// ShardFor maps a SocketID to one of k inbox shards with a stable hash.
// Same socket -> same shard, guaranteeing per-socket FIFO at the consumer.
// k <= 1 collapses to a single shard (shard 0).
func ShardFor(s SocketID, k int) int {
	if k <= 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write([]byte(s))
	return int(h.Sum32() % uint32(k))
}

// RoutingTable groups resolved targets by (nodeId, shard) so the publisher
// emits exactly once per destination inbox — cost O(destination_nodes*shards
// touched), never O(total_nodes). It is deduped by SocketID.
type RoutingTable struct {
	// buckets: nodeId -> shard -> set of socketIds
	buckets map[NodeID]map[int]map[SocketID]struct{}
	count   int
}

// BuildRoutingTable groups live sessions into a RoutingTable, deduping by
// SocketID and assigning each a shard. Sessions with an empty NodeID or
// SocketID are skipped defensively (a corrupt registry record must not crash
// routing).
func BuildRoutingTable(sessions []Session, shards int) RoutingTable {
	t := RoutingTable{buckets: make(map[NodeID]map[int]map[SocketID]struct{})}
	seen := make(map[SocketID]struct{}, len(sessions))
	for _, s := range sessions {
		if s.NodeID == "" || s.SocketID == "" {
			continue
		}
		if _, dup := seen[s.SocketID]; dup {
			continue
		}
		seen[s.SocketID] = struct{}{}
		shard := ShardFor(s.SocketID, shards)
		byShard := t.buckets[s.NodeID]
		if byShard == nil {
			byShard = make(map[int]map[SocketID]struct{})
			t.buckets[s.NodeID] = byShard
		}
		set := byShard[shard]
		if set == nil {
			set = make(map[SocketID]struct{})
			byShard[shard] = set
		}
		set[s.SocketID] = struct{}{}
		t.count++
	}
	return t
}

// Len is the number of distinct target sockets.
func (t RoutingTable) Len() int { return t.count }

// IsEmpty reports no targets.
func (t RoutingTable) IsEmpty() bool { return t.count == 0 }

// Bucket is one publish unit: a destination node inbox shard and its sockets.
type Bucket struct {
	NodeID    NodeID
	Shard     int
	SocketIDs []SocketID
}

// Buckets returns the publish units in a deterministic order (sorted by
// node then shard) so publishing is reproducible and testable. Each bucket
// becomes exactly one inbox publish.
func (t RoutingTable) Buckets() []Bucket {
	out := make([]Bucket, 0, len(t.buckets))
	nodes := make([]NodeID, 0, len(t.buckets))
	for n := range t.buckets {
		nodes = append(nodes, n)
	}
	slices.Sort(nodes)
	for _, n := range nodes {
		byShard := t.buckets[n]
		shards := make([]int, 0, len(byShard))
		for sh := range byShard {
			shards = append(shards, sh)
		}
		slices.Sort(shards)
		for _, sh := range shards {
			set := byShard[sh]
			socks := make([]SocketID, 0, len(set))
			for s := range set {
				socks = append(socks, s)
			}
			slices.Sort(socks)
			out = append(out, Bucket{NodeID: n, Shard: sh, SocketIDs: socks})
		}
	}
	return out
}
