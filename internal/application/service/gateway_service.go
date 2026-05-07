// Package service contains application-layer orchestration. Services tie
// the ports together (registry, event registry, adapter, codec) into the
// behaviours the transport layer invokes — they hold no transport state of
// their own.
package service

import (
	"context"
	"errors"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
)

// GatewayService is the entry point feature modules use to publish, manage
// rooms, and route inbound events. Construct it once, expose its
// EventRegistry to register handlers, then plumb its OnFrame/OnConnect/
// OnDisconnect into the WS transport's lifecycle hooks.
type GatewayService struct {
	registry port.ConnectionRegistry
	events   port.EventRegistry
	adapter  port.Adapter
	codec    port.Codec
}

// NewGatewayService wires the service from its ports.
func NewGatewayService(
	registry port.ConnectionRegistry,
	events port.EventRegistry,
	adapter port.Adapter,
	codec port.Codec,
) *GatewayService {
	return &GatewayService{
		registry: registry,
		events:   events,
		adapter:  adapter,
		codec:    codec,
	}
}

// EventRegistry exposes the registry feature modules use to register
// handlers (`gateway.EventRegistry().On("message:send", h)`).
func (g *GatewayService) EventRegistry() port.EventRegistry { return g.events }

// OnFrame is the FrameHandler the transport layer plugs in. It decodes
// the frame and dispatches via the event registry. Decode failures and
// handler errors are returned silently to the transport (no logger this
// phase) — Phase 3+ wires them into the structured logger.
func (g *GatewayService) OnFrame(ctx context.Context, conn port.Connection, frame []byte) {
	env, err := g.codec.Decode(frame)
	if err != nil {
		return
	}
	_ = g.events.Dispatch(ctx, conn, env.Event, env.Payload)
}

// OnConnect runs after the registry has accepted a new connection. It
// subscribes the cluster-wide user channel so messages targeted at this
// user reach this instance.
func (g *GatewayService) OnConnect(_ context.Context, conn port.Connection) {
	if user := conn.UserID(); user != "" {
		_ = g.adapter.SubscribeUser(user)
	}
}

// OnDisconnect runs after the transport's pumps exit. It removes the
// connection from the registry and tears down any user/room subscriptions
// that just emptied locally.
func (g *GatewayService) OnDisconnect(conn port.Connection) {
	emptiedRooms, removed := g.registry.Remove(conn.ID())
	if !removed {
		return
	}
	for _, r := range emptiedRooms {
		_ = g.adapter.UnsubscribeRoom(r)
	}
	if user := conn.UserID(); user != "" {
		if len(g.registry.ConnectionsForUser(user)) == 0 {
			_ = g.adapter.UnsubscribeUser(user)
		}
	}
}

// JoinRoom adds conn to room and, on transition from empty to populated,
// subscribes the room's Pub/Sub channel.
func (g *GatewayService) JoinRoom(_ context.Context, conn port.Connection, room entity.RoomID) error {
	first, err := g.registry.Join(conn.ID(), room)
	if err != nil {
		return err
	}
	if rc, ok := conn.(roomTracker); ok {
		rc.AddRoom(room)
	}
	if first {
		return g.adapter.SubscribeRoom(room)
	}
	return nil
}

// LeaveRoom removes conn from room and, on transition to empty,
// unsubscribes the room's Pub/Sub channel.
func (g *GatewayService) LeaveRoom(_ context.Context, conn port.Connection, room entity.RoomID) error {
	last, err := g.registry.Leave(conn.ID(), room)
	if err != nil {
		return err
	}
	if rc, ok := conn.(roomTracker); ok {
		rc.RemoveRoom(room)
	}
	if last {
		return g.adapter.UnsubscribeRoom(room)
	}
	return nil
}

// Emit sends a single event/payload pair to a specific connection by id.
// Local connections are served directly; remote ones hop through Pub/Sub.
func (g *GatewayService) Emit(ctx context.Context, target entity.ConnectionID, event string, payload []byte) error {
	if target == "" {
		return errors.New("gateway: empty target id")
	}
	return g.adapter.SendToConnection(ctx, target, port.AdapterMessage{Event: event, Payload: payload})
}

// EmitToUser broadcasts to every connection for the given user across the
// cluster.
func (g *GatewayService) EmitToUser(ctx context.Context, user entity.UserID, event string, payload []byte) error {
	return g.adapter.BroadcastUser(ctx, user, port.AdapterMessage{Event: event, Payload: payload})
}

// EmitToRoom broadcasts to every connection in the room across the cluster.
func (g *GatewayService) EmitToRoom(ctx context.Context, room entity.RoomID, event string, payload []byte) error {
	return g.adapter.BroadcastRoom(ctx, room, port.AdapterMessage{Event: event, Payload: payload})
}

// EmitAll broadcasts to every connection on every instance.
func (g *GatewayService) EmitAll(ctx context.Context, event string, payload []byte) error {
	return g.adapter.BroadcastAll(ctx, port.AdapterMessage{Event: event, Payload: payload})
}

// roomTracker is the optional capability the WS Connection wrapper exposes
// to keep its per-conn room cache in sync. The application layer does not
// require it — type-asserting at runtime keeps the port narrow.
type roomTracker interface {
	AddRoom(entity.RoomID)
	RemoveRoom(entity.RoomID)
}
