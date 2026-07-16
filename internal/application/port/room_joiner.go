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
}
