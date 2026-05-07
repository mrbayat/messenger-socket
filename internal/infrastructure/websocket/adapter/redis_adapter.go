// Package adapter contains the cross-instance broadcast layer. The
// RedisAdapter implements the application's Adapter port using the
// PubSub port (Redis-backed in production), so the gateway core never
// imports Redis directly.
package adapter

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// RedisAdapter implements port.Adapter on top of port.PubSub. Channel
// naming uses the configured prefix:
//
//	{prefix}:broadcast        — global fan-out
//	{prefix}:room:{roomID}    — per-room fan-out
//	{prefix}:user:{userID}    — per-user fan-out
//
// Targeted SendToConnection rides the broadcast channel and is filtered
// on the receive side by checking local ownership in the registry —
// good enough for Phase 2 and avoids a separate cluster-wide directory.
type RedisAdapter struct {
	pubsub   port.PubSub
	registry port.ConnectionRegistry
	codec    port.Codec
	prefix   string

	instanceID string

	closed atomic.Bool
	wg     sync.WaitGroup
	cancel context.CancelFunc
}

// envelope is the inter-instance wire format. It is independent of the
// client-facing codec so we can swap the latter without renegotiating with
// peers.
type envelope struct {
	Event   string `json:"e"`
	Payload []byte `json:"p,omitempty"`
	Origin  string `json:"o"`
	Room    string `json:"r,omitempty"`
	User    string `json:"u,omitempty"`
	Conn    string `json:"c,omitempty"`
}

// NewRedisAdapter constructs the adapter. It subscribes to the broadcast
// channel immediately so cluster-wide messages are not missed during the
// gap between New and Start.
func NewRedisAdapter(
	cfg config.WebSocketConfig,
	ps port.PubSub,
	reg port.ConnectionRegistry,
	codec port.Codec,
) (*RedisAdapter, func(), error) {
	if ps == nil || reg == nil || codec == nil {
		return nil, nil, errors.New("adapter: nil dependency")
	}
	a := &RedisAdapter{
		pubsub:     ps,
		registry:   reg,
		codec:      codec,
		prefix:     cfg.AdapterChannelPrefix,
		instanceID: newInstanceID(),
	}
	if err := ps.Subscribe(a.broadcastChannel()); err != nil {
		return nil, nil, fmt.Errorf("adapter: subscribe broadcast: %w", err)
	}
	return a, func() { _ = a.Close() }, nil
}

// Start runs the inbound delivery loop. It returns immediately; the loop
// keeps running until ctx is cancelled or Close is called.
func (a *RedisAdapter) Start(ctx context.Context) error {
	if a.closed.Load() {
		return errors.New("adapter: closed")
	}
	loopCtx, cancel := context.WithCancel(ctx)
	a.cancel = cancel

	a.wg.Add(1)
	go a.loop(loopCtx)
	return nil
}

// Close stops the loop and releases the inbound subscription. The adapter
// is single-use after this returns. Safe to call multiple times.
func (a *RedisAdapter) Close() error {
	if !a.closed.CompareAndSwap(false, true) {
		return nil
	}
	if a.cancel != nil {
		a.cancel()
	}
	a.wg.Wait()
	return nil
}

// BroadcastAll publishes msg to every connection on every instance. Local
// connections are served immediately to keep latency low; the Pub/Sub hop
// is only for peers.
func (a *RedisAdapter) BroadcastAll(ctx context.Context, msg port.AdapterMessage) error {
	a.deliverLocal(msg, func(_ port.Connection) bool { return true })
	msg.Origin = a.instanceID
	return a.publish(ctx, a.broadcastChannel(), msg)
}

// BroadcastRoom delivers msg to every connection in the room across the
// cluster.
func (a *RedisAdapter) BroadcastRoom(ctx context.Context, room entity.RoomID, msg port.AdapterMessage) error {
	for _, c := range a.registry.ConnectionsInRoom(room) {
		a.send(c, msg)
	}
	msg.Origin = a.instanceID
	msg.Room = room
	return a.publish(ctx, a.roomChannel(room), msg)
}

// BroadcastUser delivers msg to every connection owned by user.
func (a *RedisAdapter) BroadcastUser(ctx context.Context, user entity.UserID, msg port.AdapterMessage) error {
	for _, c := range a.registry.ConnectionsForUser(user) {
		a.send(c, msg)
	}
	msg.Origin = a.instanceID
	msg.User = user
	return a.publish(ctx, a.userChannel(user), msg)
}

// SendToConnection delivers msg to the given connection. If the connection
// is local we send directly; otherwise we publish on the broadcast channel
// with the conn target so the owning instance picks it up. This avoids a
// cluster-wide id→instance directory at the cost of broadcasting unicast
// traffic — acceptable for Phase 2 volumes.
func (a *RedisAdapter) SendToConnection(ctx context.Context, id entity.ConnectionID, msg port.AdapterMessage) error {
	if c, ok := a.registry.Get(id); ok {
		a.send(c, msg)
		return nil
	}
	msg.Origin = a.instanceID
	msg.Conn = id
	return a.publish(ctx, a.broadcastChannel(), msg)
}

// SubscribeRoom and UnsubscribeRoom mirror local registry occupancy. The
// gateway calls these on the firstLocalMember / lastLocalMember signals.
func (a *RedisAdapter) SubscribeRoom(room entity.RoomID) error {
	return a.pubsub.Subscribe(a.roomChannel(room))
}

func (a *RedisAdapter) UnsubscribeRoom(room entity.RoomID) error {
	return a.pubsub.Unsubscribe(a.roomChannel(room))
}

func (a *RedisAdapter) SubscribeUser(user entity.UserID) error {
	return a.pubsub.Subscribe(a.userChannel(user))
}

func (a *RedisAdapter) UnsubscribeUser(user entity.UserID) error {
	return a.pubsub.Unsubscribe(a.userChannel(user))
}

// loop drains pubsub messages and routes them to local connections.
func (a *RedisAdapter) loop(ctx context.Context) {
	defer a.wg.Done()
	in := a.pubsub.Messages()
	for {
		select {
		case <-ctx.Done():
			return
		case raw, ok := <-in:
			if !ok {
				return
			}
			a.handleInbound(raw)
		}
	}
}

// handleInbound decodes an inter-instance message and dispatches it to
// local connections that match the embedded targets.
func (a *RedisAdapter) handleInbound(raw port.PubSubMessage) {
	var env envelope
	if err := json.Unmarshal(raw.Payload, &env); err != nil {
		return
	}
	if env.Origin == a.instanceID {
		return // self-loop; we already delivered locally before publishing
	}
	msg := port.AdapterMessage{
		Event:   env.Event,
		Payload: env.Payload,
		Origin:  env.Origin,
		Room:    entity.RoomID(env.Room),
		User:    entity.UserID(env.User),
		Conn:    entity.ConnectionID(env.Conn),
	}

	switch {
	case msg.Conn != "":
		if c, ok := a.registry.Get(msg.Conn); ok {
			a.send(c, msg)
		}
	case msg.Room != "":
		for _, c := range a.registry.ConnectionsInRoom(msg.Room) {
			a.send(c, msg)
		}
	case msg.User != "":
		for _, c := range a.registry.ConnectionsForUser(msg.User) {
			a.send(c, msg)
		}
	default:
		a.deliverLocal(msg, func(_ port.Connection) bool { return true })
	}
}

// publish marshals msg and forwards it to channel.
func (a *RedisAdapter) publish(ctx context.Context, channel string, msg port.AdapterMessage) error {
	env := envelope{
		Event:   msg.Event,
		Payload: msg.Payload,
		Origin:  msg.Origin,
		Room:    string(msg.Room),
		User:    string(msg.User),
		Conn:    string(msg.Conn),
	}
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("adapter: marshal: %w", err)
	}
	return a.pubsub.Publish(ctx, channel, body)
}

// send encodes msg in client-facing format and forwards to conn. A full
// send buffer is silently absorbed — the connection wrapper will close
// itself on persistent failure; the adapter does not block on slow clients.
func (a *RedisAdapter) send(c port.Connection, msg port.AdapterMessage) {
	frame, err := a.codec.Encode(port.Envelope{Event: msg.Event, Payload: msg.Payload})
	if err != nil {
		return
	}
	_ = c.Send(frame)
}

// deliverLocal sends to every local connection that satisfies the filter.
func (a *RedisAdapter) deliverLocal(msg port.AdapterMessage, keep func(port.Connection) bool) {
	for _, c := range a.registry.All() {
		if keep(c) {
			a.send(c, msg)
		}
	}
}

func (a *RedisAdapter) broadcastChannel() string       { return a.prefix + ":broadcast" }
func (a *RedisAdapter) roomChannel(r entity.RoomID) string  { return a.prefix + ":room:" + string(r) }
func (a *RedisAdapter) userChannel(u entity.UserID) string  { return a.prefix + ":user:" + string(u) }

// newInstanceID returns a value that is unique per process across the
// cluster with overwhelming probability — hostname + pid + 32 bits of
// randomness — without needing a coordination service.
func newInstanceID() string {
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	host, _ := os.Hostname()
	if host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(rnd[:]))
}
