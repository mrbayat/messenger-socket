// Package routing is the domain ring of the directed-routing subsystem:
// entities, value objects, and pure invariants for delivering a message to
// the sessions that are currently connected, routed only to the nodes that
// own them. It has ZERO external imports (no Socket.IO, Dragonfly, Kafka,
// gRPC) — only the Go standard library — so the fencing and routing rules
// are unit-testable in isolation and cannot leak transport concerns inward.
//
// Terminology: the stored unit is a SESSION (one websocket = one SocketID).
// DeviceID is a stable client install id and only ever a grouping attribute
// on a session, never a fencing key. Fencing is per-session (SocketID).
package routing

import "strings"

// Typed identifiers. Each is a distinct type (not a bare string) so the
// compiler prevents mixing a UserID where a SocketID is expected.
type (
	UserID   string
	DeviceID string
	SocketID string
	NodeID   string
)

// String renders the id for logging/keys.
func (u UserID) String() string   { return string(u) }
func (d DeviceID) String() string { return string(d) }
func (s SocketID) String() string { return string(s) }
func (n NodeID) String() string   { return string(n) }

// valid reports whether an id is non-empty and free of the reserved
// delimiter used in composite index members ("|") and key separators (":").
// Rejecting these defends the registry's member encoding
// ("userId|socketId|epoch" etc.) against injection via a malformed id.
func valid(s string) bool {
	return s != "" && !strings.ContainsAny(s, "|")
}

func (u UserID) valid() bool   { return valid(string(u)) }
func (d DeviceID) valid() bool { return valid(string(d)) }
func (s SocketID) valid() bool { return valid(string(s)) }
func (n NodeID) valid() bool   { return valid(string(n)) }
