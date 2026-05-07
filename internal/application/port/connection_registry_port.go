package port

import (
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// ConnectionRegistry tracks the live connections owned by this gateway
// instance and their room/user memberships. It is the local authority —
// cluster-wide membership lives behind the Adapter.
//
// All methods must be safe for concurrent use.
type ConnectionRegistry interface {
	// Add registers a new connection. The implementation chooses whether to
	// reject duplicate IDs or replace the existing entry; either is correct
	// as long as it is consistent.
	Add(conn Connection) error

	// Remove unregisters the connection and clears its room memberships.
	// It returns the freed room IDs so the caller can decide whether to
	// unsubscribe Pub/Sub channels that just emptied locally.
	Remove(id entity.ConnectionID) (rooms []entity.RoomID, removed bool)

	// Get fetches a connection by id. The boolean reports presence.
	Get(id entity.ConnectionID) (Connection, bool)

	// Join adds a connection to a room. Returns true if the room transitioned
	// from empty to populated locally (caller can subscribe Pub/Sub).
	Join(id entity.ConnectionID, room entity.RoomID) (firstLocalMember bool, err error)

	// Leave removes a connection from a room. Returns true if the room is
	// now empty locally (caller can unsubscribe Pub/Sub).
	Leave(id entity.ConnectionID, room entity.RoomID) (lastLocalMember bool, err error)

	// ConnectionsInRoom yields every local connection currently in the room.
	// The returned slice is a snapshot owned by the caller.
	ConnectionsInRoom(room entity.RoomID) []Connection

	// ConnectionsForUser yields every local connection owned by the user.
	ConnectionsForUser(user entity.UserID) []Connection

	// All returns a snapshot of every live connection on this instance.
	All() []Connection

	// Count returns the number of registered connections.
	Count() int
}
