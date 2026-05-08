// Package event holds the canonical event-name constants the gateway
// understands. Centralising them in the domain layer prevents typos in
// handler registration and gives every layer (use cases, transport,
// metrics) a single source of truth.
//
// Naming convention: SCREAMING_SNAKE_CASE matches the TypeScript client
// contract so the same identifier appears unchanged on both sides of
// the wire.
package event

// Wire-level constants.
const (
	// MessageChannel is the fixed Socket.IO event-name on which the
	// gateway emits every server → client frame. The actual event type
	// (HEARTBEAT_ACK, MESSAGE_SENT, ...) lives inside ResponsePayload.Event.
	// Pinning the channel name here means application code cannot
	// accidentally bypass the contract — see internal/application/port/
	// emitter_port.go for enforcement.
	MessageChannel = "message"
)

// Heartbeat events.
const (
	// Heartbeat is sent by the client to verify the connection is alive.
	// The gateway replies with HeartbeatAck on the same socket.
	Heartbeat = "HEARTBEAT"

	// HeartbeatAck acknowledges a Heartbeat. Sent server → client only.
	HeartbeatAck = "HEARTBEAT_ACK"
)
