// Package dragonfly implements the ConnectionRegistry and NodeLeaseStore
// ports over a Redis-compatible store (DragonflyDB) using atomic Lua for all
// fenced mutations. It depends on the project's existing Cache port, so it
// reuses the configured client, pooling, and timeouts.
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

// Registry implements port.ConnectionRegistry. Safe for concurrent use (the
// underlying Cache client is).
type Registry struct {
	cache  appport.Cache
	pruner *pruner
}

// NewRegistry wires the registry over the shared Cache client and starts
// its background pruner; call Close on shutdown.
func NewRegistry(cache appport.Cache, log port.Logger) *Registry {
	return newRegistryWith(cache, log, defaultPruneConfig)
}

func newRegistryWith(cache appport.Cache, log port.Logger, cfg pruneConfig) *Registry {
	return &Registry{cache: cache, pruner: newPruner(cache, log, cfg)}
}

// Close flushes pending prunes and stops the pruner. Call it before the
// Cache client is closed.
func (r *Registry) Close() { r.pruner.Close() }

var _ port.ConnectionRegistry = (*Registry)(nil)

// Register runs register.lua (compare-before-write).
func (r *Registry) Register(ctx context.Context, s routing.Session, ttl time.Duration) (bool, error) {
	record, err := encodeRecord(s)
	if err != nil {
		return false, fmt.Errorf("dragonfly register: encode: %w", err)
	}
	keys := []string{sessKey(s.SocketID), userKey(s.UserID), nodeKey(s.NodeID)}
	args := []any{
		record,
		strconv.FormatUint(uint64(s.Epoch), 10),
		strconv.Itoa(int(ttl.Seconds())),
		string(s.SocketID),
		nodeMember(s),
	}
	res, err := r.cache.Eval(ctx, registerScript, keys, args)
	if err != nil {
		return false, fmt.Errorf("dragonfly register: %w", err)
	}
	return res == 1, nil
}

// Deregister runs deregister.lua (compare-and-delete).
func (r *Registry) Deregister(ctx context.Context, s routing.Session) (bool, error) {
	keys := []string{sessKey(s.SocketID), userKey(s.UserID), nodeKey(s.NodeID)}
	args := []any{string(s.SocketID), strconv.FormatUint(uint64(s.Epoch), 10)}
	res, err := r.cache.Eval(ctx, deregisterScript, keys, args)
	if err != nil {
		return false, fmt.Errorf("dragonfly deregister: %w", err)
	}
	return res == 1, nil
}

// Reap runs reap.lua for one session (fenced by dead node + member epoch).
func (r *Registry) Reap(ctx context.Context, s routing.Session, memberEpoch routing.Epoch) (bool, error) {
	keys := []string{sessKey(s.SocketID), userKey(s.UserID), nodeKey(s.NodeID)}
	args := []any{string(s.SocketID), string(s.NodeID), strconv.FormatUint(uint64(memberEpoch), 10)}
	res, err := r.cache.Eval(ctx, reapScript, keys, args)
	if err != nil {
		return false, fmt.Errorf("dragonfly reap: %w", err)
	}
	return res == 1, nil
}

// SessionsOfNode reads the node's HASH index and rebuilds reap-ready sessions.
func (r *Registry) SessionsOfNode(ctx context.Context, n routing.NodeID) ([]routing.Session, error) {
	m, err := r.cache.HGetAll(ctx, nodeKey(n))
	if err != nil {
		return nil, fmt.Errorf("dragonfly sessions-of-node: %w", err)
	}
	out := make([]routing.Session, 0, len(m))
	for socketID, member := range m {
		s, err := parseNodeMember(n, socketID, member)
		if err != nil {
			continue // skip a malformed member; TTL will reclaim its record
		}
		out = append(out, s)
	}
	return out, nil
}

// LookupByUsers resolves live sessions for many users in two round-trips
// (pipelined SMEMBERS, then one MGET over every member) regardless of how
// many users are asked for. Dead index members are skipped and handed to
// the background pruner (prune_member.lua); the user SETs carry no TTL, so
// that prune is what keeps them bounded. This is the routing hot path.
func (r *Registry) LookupByUsers(ctx context.Context, users []routing.UserID) (map[routing.UserID][]routing.Session, error) {
	out := make(map[routing.UserID][]routing.Session, len(users))
	if len(users) == 0 {
		return out, nil
	}
	// De-duplicate users, preserving one lookup each.
	uniq := make([]routing.UserID, 0, len(users))
	seen := make(map[routing.UserID]struct{}, len(users))
	for _, u := range users {
		if _, ok := seen[u]; ok {
			continue
		}
		seen[u] = struct{}{}
		uniq = append(uniq, u)
	}

	userKeys := make([]string, len(uniq))
	for i, u := range uniq {
		userKeys[i] = userKey(u)
	}
	memberSets, err := r.cache.SMembersBatch(ctx, userKeys)
	if err != nil {
		return nil, fmt.Errorf("dragonfly lookup: smembers: %w", err)
	}

	total := 0
	for _, members := range memberSets {
		total += len(members)
	}
	if total == 0 {
		return out, nil
	}
	sessKeys := make([]string, 0, total)
	for _, members := range memberSets {
		for _, sid := range members {
			sessKeys = append(sessKeys, sessKey(routing.SocketID(sid)))
		}
	}
	vals, err := r.cache.MGet(ctx, sessKeys)
	if err != nil {
		return nil, fmt.Errorf("dragonfly lookup: mget: %w", err)
	}

	var dead []pruneTarget
	k := 0
	for i, members := range memberSets {
		u := uniq[i]
		for _, sid := range members {
			v := vals[k]
			k++
			if v == nil {
				dead = append(dead, pruneTarget{user: u, socket: routing.SocketID(sid)})
				continue
			}
			s, derr := decodeRecord(v)
			if derr != nil {
				continue // skip corrupt record; TTL reclaims
			}
			out[u] = append(out[u], s)
		}
	}
	r.pruner.enqueue(dead)
	return out, nil
}

// RefreshTTL renews the whole-key TTL of many session records in one pipeline.
func (r *Registry) RefreshTTL(ctx context.Context, sessions []routing.Session, ttl time.Duration) error {
	if len(sessions) == 0 {
		return nil
	}
	keys := make([]string, len(sessions))
	for i, s := range sessions {
		keys[i] = sessKey(s.SocketID)
	}
	if err := r.cache.ExpireBatch(ctx, keys, ttl); err != nil {
		return fmt.Errorf("dragonfly refresh-ttl: %w", err)
	}
	return nil
}

// HealthCheck delegates to the Cache backend.
func (r *Registry) HealthCheck(ctx context.Context) error { return r.cache.HealthCheck(ctx) }
