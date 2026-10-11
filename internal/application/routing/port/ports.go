// Package port declares the interfaces (ports) of the directed-routing
// application ring. Every signature uses only domain (routing) types + Go
// stdlib — no Socket.IO, Dragonfly, Kafka, or gRPC types leak inward.
// Infrastructure adapters implement these; use cases depend only on them.
package port

import (
	"context"
	"time"

	"socket-gateway-service/internal/domain/routing"
)

// ConnectionRegistry is the atomic, fenced source of shared truth (backed by
// Dragonfly Lua). All multi-key mutations are single atomic scripts — there
// is no read-modify-write in Go.
type ConnectionRegistry interface {
	// Register applies register.lua (compare-before-write). won=false means a
	// newer registration of this SocketID already exists.
	Register(ctx context.Context, s routing.Session, ttl time.Duration) (won bool, err error)
	// Deregister applies deregister.lua (compare-and-delete). removed=false
	// means a newer epoch owns this SocketID and nothing was touched.
	Deregister(ctx context.Context, s routing.Session) (removed bool, err error)
	// LookupByUsers resolves live sessions for many users, pruning dead index
	// members atomically (prune_member.lua). This is the routing hot path.
	LookupByUsers(ctx context.Context, users []routing.UserID) (map[routing.UserID][]routing.Session, error)
	// SessionsOfNode lists a node's sessions for reaping (nodeId -> members).
	SessionsOfNode(ctx context.Context, n routing.NodeID) ([]routing.Session, error)
	// Reap applies reap.lua for one session (fenced by node + epoch).
	Reap(ctx context.Context, s routing.Session, memberEpoch routing.Epoch) (reaped bool, err error)
	// RegisterBatch applies register.lua to every session in pipelined
	// round-trips. Each script run is atomic on its own; the batch is not.
	// out[i] belongs to sessions[i]; a non-nil Err means that session's
	// outcome is unknown (it may or may not have been written).
	RegisterBatch(ctx context.Context, sessions []routing.Session, ttl time.Duration) []RegisterResult
	// ReapBatch applies reap.lua to every session in pipelined round-trips.
	// Each session's NodeID is the dead node and its Epoch the member epoch
	// read by SessionsOfNode. out[i] belongs to sessions[i].
	ReapBatch(ctx context.Context, sessions []routing.Session) []ReapResult
	// RefreshTTL renews the whole-key TTL on many sessions in one pipeline.
	RefreshTTL(ctx context.Context, sessions []routing.Session, ttl time.Duration) error
	// HealthCheck pings the registry backend (readiness).
	HealthCheck(ctx context.Context) error
}

// RegisterResult is one RegisterBatch outcome. Won=false with Err==nil means
// a newer registration of the socket already exists.
type RegisterResult struct {
	Won bool
	Err error
}

// ReapOutcome is what reap.lua did with one session.
type ReapOutcome int

const (
	// ReapRemoved: record, user member and node field deleted.
	ReapRemoved ReapOutcome = iota + 1
	// ReapAlreadyGone: no record; the stale user member and node field
	// were removed.
	ReapAlreadyGone
	// ReapMovedNode: the record belongs to another node; only the stale
	// field of the dead node's hash was removed.
	ReapMovedNode
	// ReapNewerEpoch: the dead node holds a newer epoch than the snapshot;
	// nothing touched (a later scan sees the new epoch).
	ReapNewerEpoch
	// ReapLeaseAlive: the node's lease exists; nothing touched.
	ReapLeaseAlive
	// ReapUnreadable: the record could not be decoded; nothing touched
	// (its TTL reclaims it, and a later scan finishes the cleanup).
	ReapUnreadable
)

// ReapResult is one ReapBatch outcome. Outcome is meaningful only when Err
// is nil; a non-nil Err means the session's state is unknown.
type ReapResult struct {
	Outcome ReapOutcome
	Err     error
}

// FinalizeOutcome is what FinalizeReap decided.
type FinalizeOutcome int

const (
	// FinalizeDone: membership, candidate and lock removed.
	FinalizeDone FinalizeOutcome = iota + 1
	// FinalizeNodeNotEmpty: the node's session hash still has fields.
	FinalizeNodeNotEmpty
	// FinalizeLeaseAlive: the node's lease exists.
	FinalizeLeaseAlive
	// FinalizeLockLost: the reap lock is no longer held by this token.
	FinalizeLockLost
)

// ResolveResult is the resolver's output: the publish plan (Table), the
// socket->identity map used to attribute publish/dispatch misses, and the
// NoConnection/RegistryUnavailable misses discovered during resolution.
type ResolveResult struct {
	Table    routing.RoutingTable
	Identity map[routing.SocketID]routing.Recipient
	Misses   []routing.DeliveryMiss
}

// ConnectionResolver turns recipients into a RoutingTable via a short-TTL
// local cache in front of the registry. It reports NoConnection misses for
// recipients with zero live sessions.
type ConnectionResolver interface {
	Resolve(ctx context.Context, m routing.OutboundMessage) (ResolveResult, error)
}

// MessageRouter orchestrates resolve -> publish and returns the outcome
// including every reported miss.
type MessageRouter interface {
	Route(ctx context.Context, m routing.OutboundMessage) (routing.DeliveryOutcome, error)
}

// InboxTarget is one destination socket plus the identity needed to attribute
// a destination-side miss (SocketGone / InboxOverflow) without a registry
// read.
type InboxTarget struct {
	SocketID routing.SocketID
	UserID   routing.UserID
	DeviceID routing.DeviceID
}

// InboxEnvelope is the wire unit delivered to a destination node inbox — one
// per (node,shard) bucket. It is an application DTO (not domain): opaque
// payload + the targets on that node/shard + trace id. Grouping targets per
// bucket means one marshal + one publish per destination shard
// (O(destination_nodes*shards)).
type InboxEnvelope struct {
	MessageID string
	Targets   []InboxTarget
	Payload   []byte
	TraceID   string
	// Event is the logical event name inside Payload (telemetry only).
	// Empty when the sender did not know it, e.g. an older node.
	Event string
}

// RoutingPublisher publishes one envelope to a single destination node inbox
// shard. It surfaces the subscriber count so a resubscribe gap (0 receivers)
// is reported as a miss by the caller.
type RoutingPublisher interface {
	PublishToNode(ctx context.Context, node routing.NodeID, shard int, env InboxEnvelope) (receivers int, err error)
}

// TransportAdapter is the pub/sub substrate (dedicated Dragonfly client). No
// backend types leak; payloads are bytes. Publish returns the subscriber
// count. Subscribe owns auto-reconnect + re-subscribe internally.
type TransportAdapter interface {
	Publish(ctx context.Context, channel string, payload []byte) (receivers int, err error)
	Subscribe(ctx context.Context, channels ...string) (<-chan TransportMessage, error)
	HealthCheck(ctx context.Context) error
	Close() error
}

// TransportMessage is one received inbox frame.
type TransportMessage struct {
	Channel string
	Payload []byte
}

// NodeDispatcher owns this node's inbox subscription and drains it into the
// local dispatch path (dedup + local emit + miss reporting).
type NodeDispatcher interface {
	Run(ctx context.Context) error
}

// LocalSocketDispatcher emits to a LOCAL socket by id (never cross-node).
// found=false means the socket is not on this node (report SocketGone).
// eventName labels delivery telemetry; empty means derive it from payload.
type LocalSocketDispatcher interface {
	EmitLocal(ctx context.Context, socketID routing.SocketID, eventName string, payload []byte) (found bool, err error)
}

// HeartbeatManager renews the node lease and refreshes per-session TTLs in
// batched/pipelined operations, and drives the reaper.
type HeartbeatManager interface {
	Start(ctx context.Context) error
	// TouchSession buffers a session for the next batched TTL flush (called
	// from the client HEARTBEAT path).
	TouchSession(s routing.Session)
}

// NodeLeaseStore owns node liveness + the reaper's coordination primitives.
// The grace logic (a node must be continuously absent for >= grace before it
// is reap-eligible) lives in the implementation.
type NodeLeaseStore interface {
	// RenewLease (re)sets this node's lease with ttl and records membership,
	// atomically. continuous is true only if the lease existed right before
	// and was written by this process; false means it lapsed (or another
	// process holds the node id) and local sessions must be re-asserted.
	RenewLease(ctx context.Context, node routing.NodeID, ttl time.Duration) (continuous bool, err error)
	// Deregister releases this process's lease on graceful shutdown. A lease
	// held by another incarnation is left alone. Registry membership is
	// dropped only when the node has no sessions left; otherwise the node
	// stays visible so the reaper cleans the leftovers after the grace.
	Deregister(ctx context.Context, node routing.NodeID) error
	// CandidateDeadNodes returns nodes in the registry whose lease has been
	// continuously absent for at least grace.
	CandidateDeadNodes(ctx context.Context, grace time.Duration) ([]routing.NodeID, error)
	// LeaseAlive reports whether a node's lease currently exists (re-check
	// after acquiring the reap lock).
	LeaseAlive(ctx context.Context, node routing.NodeID) (bool, error)
	// AcquireReapLock takes the single-reaper lock for a node and returns
	// the unique token that proves ownership.
	AcquireReapLock(ctx context.Context, node routing.NodeID, ttl time.Duration) (token string, acquired bool, err error)
	// RenewReapLock extends the lock to ttl only if token still owns it.
	RenewReapLock(ctx context.Context, node routing.NodeID, token string, ttl time.Duration) (owned bool, err error)
	// ReleaseReapLock deletes the lock only if token still owns it.
	ReleaseReapLock(ctx context.Context, node routing.NodeID, token string) (released bool, err error)
	// FinalizeReap atomically removes the node's membership, candidacy and
	// lock, but only if its session hash is empty, its lease is absent and
	// token still owns the lock. Any other outcome changes nothing.
	FinalizeReap(ctx context.Context, node routing.NodeID, token string) (FinalizeOutcome, error)
}

// MissReporter is the ONLY hand-off to the durable/offline path (out of
// scope). Implemented outside this subsystem; must be non-blocking and
// never error the caller (best-effort).
type MissReporter interface {
	ReportMiss(ctx context.Context, m routing.DeliveryMiss)
}

// NodeIdentity provides the stable per-process node id and its inbox
// channels. Constructed once at boot.
type NodeIdentity interface {
	NodeID() routing.NodeID
	ShardCount() int
	InboxChannel(shard int) string
	InboxChannels() []string
}

// EpochAllocator issues node-local, strictly-increasing epochs per SocketID.
// A SocketID is owned by exactly one node, so allocation is node-local (no
// Dragonfly op). Re-assert calls Next again to bump the epoch.
type EpochAllocator interface {
	Next(socketID routing.SocketID) routing.Epoch
	// Forget releases a session's local counter on disconnect (bounded memory).
	Forget(socketID routing.SocketID)
}

// Support ports (small, single-purpose; keep infra out of use cases).
type (
	// Clock returns the current time (injected for determinism/testing).
	Clock interface{ Now() time.Time }
	// IDGenerator issues message/trace ids.
	IDGenerator interface {
		NewMessageID() string
		NewTraceID() string
	}
	// Logger is the structured logger port (avoids importing slog into
	// use cases directly, keeping the ring pure and mockable).
	Logger interface {
		Info(msg string, kv ...any)
		Warn(msg string, kv ...any)
		Error(msg string, kv ...any)
	}
)
