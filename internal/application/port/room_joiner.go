package port

import "context"

// RoomJoiner abstracts membership management for Socket.IO rooms — the
// application layer never sees Socket.IO types. Use cases take a
// socket id and a room name (built by the centralised namer in
// internal/domain/chat/room) and the concrete adapter looks up the
// socket on the server and joins/leaves it.
//
// The port keeps both verbs together (rather than splitting into
// RoomJoiner / RoomLeaver siblings) because every use case that
// participates in a room lifecycle naturally pairs the two — CHAT_JOIN
// and CHAT_LEAVE being the canonical example. Splitting forced one
// extra binding without buying any consumer real isolation.
type RoomJoiner interface {
	Join(ctx context.Context, socketID, roomName string) error
	Leave(ctx context.Context, socketID, roomName string) error

	// EvictAll removes EVERY socket currently in roomName from that
	// room (the room itself becomes empty). Used to tear a room down
	// for all members at once — e.g. when one party leaves a DIRECT
	// call, ending it for both. Distinct from Leave, which drops a
	// single socket. Idempotent: evicting an empty/absent room is a
	// no-op.
	EvictAll(ctx context.Context, roomName string) error
}
