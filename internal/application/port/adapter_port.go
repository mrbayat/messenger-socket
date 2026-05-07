package port

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// AdapterMessage is the wire shape published over Pub/Sub for cross-instance
// fan-out. Origin lets receivers ignore their own publishes and avoid
// double-delivery to local connections.
type AdapterMessage struct {
	// Event is the named event being broadcast. Handlers on the receiving
	// side use this to route delivery.
	Event string

	// Payload is the opaque body delivered to clients.
	Payload []byte

	// Origin identifies the publishing instance. Receivers compare this
	// against their own InstanceID and skip self-loops.
	Origin string

	// Targets carries optional addressing (room id, user id, conn id).
	// Empty means broadcast-to-all.
	Room entity.RoomID
	User entity.UserID
	Conn entity.ConnectionID
}

// Adapter is the cross-instance broadcast abstraction. Implementations use
// Pub/Sub (or another transport) to fan messages out to peer instances and
// deliver inbound messages to their local connections.
//
// SubscribeRoom / UnsubscribeRoom are driven by the registry's
// firstLocalMember / lastLocalMember signals so the gateway only listens to
// channels it actually has subscribers for.
type Adapter interface {
	// Start kicks off the inbound delivery loop. It returns immediately;
	// the loop exits when ctx is cancelled or Close is called.
	Start(ctx context.Context) error

	// Close tears down all subscriptions and stops the delivery loop.
	Close() error

	// BroadcastAll publishes msg to every connection on every instance.
	BroadcastAll(ctx context.Context, msg AdapterMessage) error

	// BroadcastRoom publishes msg to every connection in the room across
	// the cluster. Local delivery happens directly; cross-instance hops
	// through Pub/Sub.
	BroadcastRoom(ctx context.Context, room entity.RoomID, msg AdapterMessage) error

	// BroadcastUser publishes msg to every connection owned by user.
	BroadcastUser(ctx context.Context, user entity.UserID, msg AdapterMessage) error

	// SendToConnection delivers msg to a specific connection if it is local;
	// otherwise it publishes to the connection's Pub/Sub channel.
	SendToConnection(ctx context.Context, id entity.ConnectionID, msg AdapterMessage) error

	// SubscribeRoom and UnsubscribeRoom mirror the local registry's room
	// occupancy. The Adapter listens to the room's Pub/Sub channel only
	// while at least one local member is present.
	SubscribeRoom(room entity.RoomID) error
	UnsubscribeRoom(room entity.RoomID) error

	// SubscribeUser / UnsubscribeUser do the same for user-scoped channels.
	SubscribeUser(user entity.UserID) error
	UnsubscribeUser(user entity.UserID) error
}
