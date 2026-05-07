// Package entity holds the gateway's domain types. These types must remain
// pure Go: no transport, persistence, or framework imports. They model
// identity and state, not behaviour.
package entity

import "time"

// ConnectionID uniquely identifies a connected client across the cluster.
// Generated at handshake time and stable for the connection's lifetime.
type ConnectionID string

// UserID identifies the authenticated user behind a connection. A single
// user may hold multiple connections (different devices / tabs).
type UserID string

// RoomID names a logical broadcast group (chat, channel, presence scope).
type RoomID string

// Connection captures the metadata associated with a live client. It is the
// identity record consumed by the registry and the event handlers; it does
// not hold the underlying network transport (that lives in the WS adapter).
type Connection struct {
	ID          ConnectionID
	UserID      UserID
	ConnectedAt time.Time
	Rooms       map[RoomID]struct{}
	Attributes  map[string]string
}

// NewConnection allocates an empty Connection with the given identifiers
// and the current timestamp. The Rooms and Attributes maps are pre-allocated
// so callers can mutate them without nil checks.
func NewConnection(id ConnectionID, user UserID) *Connection {
	return &Connection{
		ID:          id,
		UserID:      user,
		ConnectedAt: time.Now().UTC(),
		Rooms:       make(map[RoomID]struct{}),
		Attributes:  make(map[string]string),
	}
}

// Join records that the connection is now a member of the named room.
// Returns true if the membership was newly added.
func (c *Connection) Join(room RoomID) bool {
	if _, ok := c.Rooms[room]; ok {
		return false
	}
	c.Rooms[room] = struct{}{}
	return true
}

// Leave removes the connection's membership in the named room. Returns true
// if a membership was removed.
func (c *Connection) Leave(room RoomID) bool {
	if _, ok := c.Rooms[room]; !ok {
		return false
	}
	delete(c.Rooms, room)
	return true
}

// InRoom reports whether the connection is currently a member of the room.
func (c *Connection) InRoom(room RoomID) bool {
	_, ok := c.Rooms[room]
	return ok
}
