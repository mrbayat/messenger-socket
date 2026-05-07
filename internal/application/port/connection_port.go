package port

import (
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// Connection is the handler-facing view of a live client. It exposes the
// minimum behaviour an event handler needs — identity, room membership, and
// the ability to send a payload — without leaking the underlying transport.
//
// The WS adapter implements this; tests can stub it without spinning up a
// real socket.
type Connection interface {
	ID() entity.ConnectionID
	UserID() entity.UserID

	// Send enqueues a payload for delivery. Implementations must be
	// non-blocking on the hot path; if the per-connection send buffer is
	// full, ErrSendBufferFull is returned and the caller decides whether to
	// retry, drop, or close the connection.
	Send(payload []byte) error

	// Close terminates the connection with the given reason string. Safe to
	// call multiple times.
	Close(reason string) error

	// Rooms returns a snapshot of the rooms the connection currently belongs
	// to. The returned slice is owned by the caller.
	Rooms() []entity.RoomID

	// Attributes is the per-connection scratch map used by middleware to
	// stash auth claims and similar request-scoped data.
	SetAttribute(key, value string)
	GetAttribute(key string) (string, bool)
}
