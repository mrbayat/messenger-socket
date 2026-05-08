package port

import "context"

// Emitter is the handler-facing port for sending Socket.IO frames to
// clients. It is intentionally narrow (per ISP) so use cases depend only
// on what they actually need — emitting frames — without seeing the
// Socket.IO server type.
//
// Contract: every outbound frame is emitted on the fixed Socket.IO
// channel name "message" (see event.MessageChannel). The real event type
// (HEARTBEAT_ACK, MESSAGE_SENT, ...) MUST live inside the payload's
// `event` field — typically by passing a response.ResponsePayload[T]
// produced by the response builder. The Emitter API deliberately omits
// any event-name parameter so application code cannot accidentally use a
// different channel.
//
// Use cases construct the payload with the response builder and pass it
// here; implementations forward it through Socket.IO, which JSON-encodes
// it for the wire (full v4 protocol compatibility).
type Emitter interface {
	// EmitToSocket delivers payload to a single socket identified by
	// its Socket.IO socket id. Cross-instance routing is handled by the
	// Redis adapter when the target is on another node.
	EmitToSocket(ctx context.Context, socketID string, payload any) error

	// EmitToRoom delivers payload to every socket in the named room
	// across the cluster.
	EmitToRoom(ctx context.Context, room string, payload any) error

	// EmitToAll delivers payload to every connected socket on every
	// instance.
	EmitToAll(ctx context.Context, payload any) error
}
