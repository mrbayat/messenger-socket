package entity

// Room represents a named broadcast group as seen on a single instance.
// The cluster-wide membership is managed by the Adapter via Pub/Sub.
type Room struct {
	ID      RoomID
	Members map[ConnectionID]struct{}
}

// NewRoom allocates an empty Room with the given id.
func NewRoom(id RoomID) *Room {
	return &Room{
		ID:      id,
		Members: make(map[ConnectionID]struct{}),
	}
}

// Add records the connection as a member of the room. Returns true if the
// connection was newly added.
func (r *Room) Add(c ConnectionID) bool {
	if _, ok := r.Members[c]; ok {
		return false
	}
	r.Members[c] = struct{}{}
	return true
}

// Remove drops the connection's membership. Returns true if a membership
// was actually removed.
func (r *Room) Remove(c ConnectionID) bool {
	if _, ok := r.Members[c]; !ok {
		return false
	}
	delete(r.Members, c)
	return true
}

// Empty reports whether the room has no local members. The Adapter uses
// this signal to decide when to unsubscribe from the room's Pub/Sub channel.
func (r *Room) Empty() bool { return len(r.Members) == 0 }

// Size returns the number of local members.
func (r *Room) Size() int { return len(r.Members) }
