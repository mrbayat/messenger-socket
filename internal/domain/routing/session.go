package routing

import "time"

// Session is the aggregate stored in the Connection Registry: one live
// websocket, on one node, for one device of one user, fenced by Epoch.
// A device may have many concurrent Sessions (distinct SocketIDs); routing
// reaches all of them.
type Session struct {
	UserID          UserID
	DeviceID        DeviceID
	SocketID        SocketID
	NodeID          NodeID
	Epoch           Epoch
	ConnectedAt     time.Time
	LastHeartbeatAt time.Time
	Meta            map[string]string
}

// NewSession constructs a validated Session. It enforces the domain
// invariants (all ids present and delimiter-free, epoch > 0,
// LastHeartbeatAt not before ConnectedAt). connectedAt is injected so the
// domain stays clock-free.
func NewSession(
	u UserID, d DeviceID, s SocketID, n NodeID, e Epoch, connectedAt time.Time, meta map[string]string,
) (Session, error) {
	if !u.valid() {
		return Session{}, ErrInvalidUserID
	}
	if !d.valid() {
		return Session{}, ErrInvalidDeviceID
	}
	if !s.valid() {
		return Session{}, ErrInvalidSocketID
	}
	if !n.valid() {
		return Session{}, ErrInvalidNodeID
	}
	if e.IsZero() {
		return Session{}, ErrInvalidEpoch
	}
	return Session{
		UserID:          u,
		DeviceID:        d,
		SocketID:        s,
		NodeID:          n,
		Epoch:           e,
		ConnectedAt:     connectedAt,
		LastHeartbeatAt: connectedAt,
		Meta:            meta,
	}, nil
}

// WithHeartbeat returns a copy whose LastHeartbeatAt is advanced. Value
// semantics keep the stored copy immutable from a caller's view.
func (s Session) WithHeartbeat(at time.Time) Session {
	s.LastHeartbeatAt = at
	return s
}

// WithEpoch returns a copy bumped to a higher epoch (used on re-assert).
func (s Session) WithEpoch(e Epoch) Session {
	s.Epoch = e
	return s
}
