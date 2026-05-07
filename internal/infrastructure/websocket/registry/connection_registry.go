// Package registry contains the in-memory data structures the gateway uses
// to track local connections and inbound event handlers. Cluster-wide
// coordination lives behind the Adapter port.
package registry

import (
	"hash/fnv"
	"sync"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// connShard owns a slice of the connection-id keyspace. Sharding splits the
// hot Add/Get/Remove path across N independent locks so a million-connection
// instance does not bottleneck on a single mutex.
type connShard struct {
	mu    sync.RWMutex
	conns map[entity.ConnectionID]port.Connection
}

// ConnectionRegistry is the local connection database. It is safe for
// concurrent use; Add/Get/Remove never block on broadcast iteration and
// vice versa.
type ConnectionRegistry struct {
	shards []*connShard
	mask   uint64

	roomsMu sync.RWMutex
	rooms   map[entity.RoomID]map[entity.ConnectionID]struct{}

	usersMu sync.RWMutex
	users   map[entity.UserID]map[entity.ConnectionID]struct{}
}

// NewConnectionRegistry constructs a registry with at least requestedShards
// shards. The actual count is rounded up to the next power of two so the
// hash-to-shard mapping reduces to a bitmask AND.
func NewConnectionRegistry(requestedShards int) *ConnectionRegistry {
	n := nextPow2(requestedShards)
	r := &ConnectionRegistry{
		shards: make([]*connShard, n),
		mask:   uint64(n - 1),
		rooms:  make(map[entity.RoomID]map[entity.ConnectionID]struct{}),
		users:  make(map[entity.UserID]map[entity.ConnectionID]struct{}),
	}
	for i := range r.shards {
		r.shards[i] = &connShard{conns: make(map[entity.ConnectionID]port.Connection)}
	}
	return r
}

func (r *ConnectionRegistry) shardFor(id entity.ConnectionID) *connShard {
	h := fnv.New64a()
	_, _ = h.Write([]byte(id))
	return r.shards[h.Sum64()&r.mask]
}

// Add registers a new connection. Returns ErrConnectionExists if the id is
// already taken so callers can decide whether to reject or close-and-replace.
func (r *ConnectionRegistry) Add(c port.Connection) error {
	s := r.shardFor(c.ID())
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.conns[c.ID()]; ok {
		return ErrConnectionExists
	}
	s.conns[c.ID()] = c

	if user := c.UserID(); user != "" {
		r.usersMu.Lock()
		set, ok := r.users[user]
		if !ok {
			set = make(map[entity.ConnectionID]struct{})
			r.users[user] = set
		}
		set[c.ID()] = struct{}{}
		r.usersMu.Unlock()
	}
	return nil
}

// Remove unregisters the connection and clears its room/user memberships.
// It returns the rooms that emptied locally as a result so the caller can
// unsubscribe Pub/Sub channels.
func (r *ConnectionRegistry) Remove(id entity.ConnectionID) ([]entity.RoomID, bool) {
	s := r.shardFor(id)
	s.mu.Lock()
	c, ok := s.conns[id]
	if ok {
		delete(s.conns, id)
	}
	s.mu.Unlock()
	if !ok {
		return nil, false
	}

	if user := c.UserID(); user != "" {
		r.usersMu.Lock()
		if set, exists := r.users[user]; exists {
			delete(set, id)
			if len(set) == 0 {
				delete(r.users, user)
			}
		}
		r.usersMu.Unlock()
	}

	var emptied []entity.RoomID
	rooms := c.Rooms()
	if len(rooms) > 0 {
		r.roomsMu.Lock()
		for _, room := range rooms {
			set, exists := r.rooms[room]
			if !exists {
				continue
			}
			delete(set, id)
			if len(set) == 0 {
				delete(r.rooms, room)
				emptied = append(emptied, room)
			}
		}
		r.roomsMu.Unlock()
	}
	return emptied, true
}

// Get returns the connection registered under id, or false if absent.
func (r *ConnectionRegistry) Get(id entity.ConnectionID) (port.Connection, bool) {
	s := r.shardFor(id)
	s.mu.RLock()
	c, ok := s.conns[id]
	s.mu.RUnlock()
	return c, ok
}

// Join records that id is now a member of room. Returns true if the room
// was empty locally before this call (i.e. the gateway should subscribe
// Pub/Sub for it).
func (r *ConnectionRegistry) Join(id entity.ConnectionID, room entity.RoomID) (bool, error) {
	if _, ok := r.Get(id); !ok {
		return false, ErrConnectionNotFound
	}

	r.roomsMu.Lock()
	set, exists := r.rooms[room]
	first := !exists
	if !exists {
		set = make(map[entity.ConnectionID]struct{})
		r.rooms[room] = set
	}
	set[id] = struct{}{}
	r.roomsMu.Unlock()
	return first, nil
}

// Leave removes id from room. Returns true if the room is now empty
// locally (i.e. the gateway should unsubscribe Pub/Sub for it).
func (r *ConnectionRegistry) Leave(id entity.ConnectionID, room entity.RoomID) (bool, error) {
	r.roomsMu.Lock()
	set, exists := r.rooms[room]
	if !exists {
		r.roomsMu.Unlock()
		return false, nil
	}
	delete(set, id)
	last := len(set) == 0
	if last {
		delete(r.rooms, room)
	}
	r.roomsMu.Unlock()
	return last, nil
}

// ConnectionsInRoom returns a snapshot of every local connection in the
// room. The returned slice is safe to iterate without holding any lock.
func (r *ConnectionRegistry) ConnectionsInRoom(room entity.RoomID) []port.Connection {
	r.roomsMu.RLock()
	set, ok := r.rooms[room]
	if !ok {
		r.roomsMu.RUnlock()
		return nil
	}
	ids := make([]entity.ConnectionID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	r.roomsMu.RUnlock()

	out := make([]port.Connection, 0, len(ids))
	for _, id := range ids {
		if c, ok := r.Get(id); ok {
			out = append(out, c)
		}
	}
	return out
}

// ConnectionsForUser returns a snapshot of every local connection owned by
// the given user.
func (r *ConnectionRegistry) ConnectionsForUser(user entity.UserID) []port.Connection {
	r.usersMu.RLock()
	set, ok := r.users[user]
	if !ok {
		r.usersMu.RUnlock()
		return nil
	}
	ids := make([]entity.ConnectionID, 0, len(set))
	for id := range set {
		ids = append(ids, id)
	}
	r.usersMu.RUnlock()

	out := make([]port.Connection, 0, len(ids))
	for _, id := range ids {
		if c, ok := r.Get(id); ok {
			out = append(out, c)
		}
	}
	return out
}

// All returns a snapshot of every live connection on this instance.
func (r *ConnectionRegistry) All() []port.Connection {
	out := make([]port.Connection, 0)
	for _, s := range r.shards {
		s.mu.RLock()
		for _, c := range s.conns {
			out = append(out, c)
		}
		s.mu.RUnlock()
	}
	return out
}

// Count returns the number of registered connections.
func (r *ConnectionRegistry) Count() int {
	total := 0
	for _, s := range r.shards {
		s.mu.RLock()
		total += len(s.conns)
		s.mu.RUnlock()
	}
	return total
}

// nextPow2 returns the smallest power of two >= n, with a minimum of 1.
func nextPow2(n int) int {
	if n < 1 {
		return 1
	}
	p := 1
	for p < n {
		p <<= 1
	}
	return p
}
