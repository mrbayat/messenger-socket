// Package ws contains the WebSocket transport layer: HTTP upgrade,
// per-connection pumps, and the bridge into the application's gateway
// service. Choice of underlying library: gorilla/websocket — battle-tested
// across many production deployments, smallest API surface to learn, and
// permissive license (BSD-2). nhooyr.io/websocket / coder/websocket is a
// fine alternative; gorilla wins on track record.
package ws

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/entity"
	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// FrameHandler is invoked once per inbound WebSocket text/binary frame.
// The Connection's read pump runs this serially per connection so handlers
// see frames in arrival order.
type FrameHandler func(ctx context.Context, conn port.Connection, frame []byte)

// CloseHandler is invoked exactly once when a connection's read or write
// pump exits — whether due to client disconnect, ping timeout, or server
// close. Implementations typically deregister the connection.
type CloseHandler func(conn port.Connection)

// Connection wraps a *websocket.Conn and implements port.Connection.
// All public methods are safe for concurrent use; reads happen on the
// read pump goroutine, writes are serialised through sendQueue.
type Connection struct {
	id   entity.ConnectionID
	user entity.UserID
	ws   *websocket.Conn
	cfg  config.WebSocketConfig

	sendQueue chan []byte
	closeOnce sync.Once
	closed    chan struct{}
	closeMsg  string

	attrsMu sync.RWMutex
	attrs   map[string]string

	roomsMu sync.RWMutex
	rooms   map[entity.RoomID]struct{}

	onFrame FrameHandler
	onClose CloseHandler

	closeFlag atomic.Bool
}

// NewConnection wraps an upgraded *websocket.Conn. The caller is expected
// to register conn with the registry before invoking Run; Run blocks
// until the pumps exit.
func NewConnection(
	id entity.ConnectionID,
	user entity.UserID,
	ws *websocket.Conn,
	cfg config.WebSocketConfig,
	onFrame FrameHandler,
	onClose CloseHandler,
) *Connection {
	return &Connection{
		id:        id,
		user:      user,
		ws:        ws,
		cfg:       cfg,
		sendQueue: make(chan []byte, cfg.SendQueueSize),
		closed:    make(chan struct{}),
		attrs:     make(map[string]string),
		rooms:     make(map[entity.RoomID]struct{}),
		onFrame:   onFrame,
		onClose:   onClose,
	}
}

// ID implements port.Connection.
func (c *Connection) ID() entity.ConnectionID { return c.id }

// UserID implements port.Connection.
func (c *Connection) UserID() entity.UserID { return c.user }

// Send enqueues a payload for delivery. Returns ErrSendBufferFull when the
// outbound queue is saturated (the caller — typically the adapter — drops
// the frame; persistent slow consumers are eventually closed by the read
// pump's pong timeout).
func (c *Connection) Send(payload []byte) error {
	if c.closeFlag.Load() {
		return port.ErrConnectionClosed
	}
	select {
	case c.sendQueue <- payload:
		return nil
	default:
		return port.ErrSendBufferFull
	}
}

// Close terminates the connection with the given reason. Safe to call
// multiple times. The first call wins; subsequent calls are no-ops.
func (c *Connection) Close(reason string) error {
	c.closeOnce.Do(func() {
		c.closeFlag.Store(true)
		c.closeMsg = reason
		close(c.closed)
		// Best-effort close frame; ignore the error since the peer may be gone.
		_ = c.ws.WriteControl(
			websocket.CloseMessage,
			websocket.FormatCloseMessage(websocket.CloseNormalClosure, reason),
			time.Now().Add(c.cfg.WriteTimeout),
		)
		_ = c.ws.Close()
	})
	return nil
}

// Rooms returns a snapshot of the connection's current room memberships.
func (c *Connection) Rooms() []entity.RoomID {
	c.roomsMu.RLock()
	defer c.roomsMu.RUnlock()
	out := make([]entity.RoomID, 0, len(c.rooms))
	for r := range c.rooms {
		out = append(out, r)
	}
	return out
}

// AddRoom records membership locally on the connection. The registry is
// the source of truth across the cluster — this is just the per-conn cache.
func (c *Connection) AddRoom(r entity.RoomID) {
	c.roomsMu.Lock()
	c.rooms[r] = struct{}{}
	c.roomsMu.Unlock()
}

// RemoveRoom drops local membership.
func (c *Connection) RemoveRoom(r entity.RoomID) {
	c.roomsMu.Lock()
	delete(c.rooms, r)
	c.roomsMu.Unlock()
}

// SetAttribute stores a per-connection scratch value (used by middleware
// to pass auth claims into handlers, etc.).
func (c *Connection) SetAttribute(k, v string) {
	c.attrsMu.Lock()
	c.attrs[k] = v
	c.attrsMu.Unlock()
}

// GetAttribute fetches a scratch value previously set with SetAttribute.
func (c *Connection) GetAttribute(k string) (string, bool) {
	c.attrsMu.RLock()
	v, ok := c.attrs[k]
	c.attrsMu.RUnlock()
	return v, ok
}

// Run starts the read and write pumps and blocks until both exit. The
// caller's ctx cancels the pumps; the close handler runs once before
// Run returns.
func (c *Connection) Run(ctx context.Context) {
	c.ws.SetReadLimit(c.cfg.MaxMessageSize)
	_ = c.ws.SetReadDeadline(time.Now().Add(c.cfg.PingInterval + c.cfg.PingTimeout))
	c.ws.SetPongHandler(func(string) error {
		return c.ws.SetReadDeadline(time.Now().Add(c.cfg.PingInterval + c.cfg.PingTimeout))
	})

	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); c.writePump(ctx) }()
	go func() { defer wg.Done(); c.readPump(ctx) }()
	wg.Wait()

	if c.onClose != nil {
		c.onClose(c)
	}
}

// readPump drains inbound frames and dispatches them through onFrame.
// Exits on read error, close, or ctx cancellation.
func (c *Connection) readPump(ctx context.Context) {
	defer c.Close("read pump exit")
	for {
		if ctx.Err() != nil {
			return
		}
		_, frame, err := c.ws.ReadMessage()
		if err != nil {
			return
		}
		if c.onFrame != nil {
			c.onFrame(ctx, c, frame)
		}
	}
}

// writePump moves frames from sendQueue onto the wire and emits periodic
// pings. Exits on write error, close, or ctx cancellation.
func (c *Connection) writePump(ctx context.Context) {
	ticker := time.NewTicker(c.cfg.PingInterval)
	defer ticker.Stop()
	defer c.Close("write pump exit")

	for {
		select {
		case <-ctx.Done():
			return
		case <-c.closed:
			return
		case payload, ok := <-c.sendQueue:
			if !ok {
				return
			}
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
			if err := c.ws.WriteMessage(websocket.TextMessage, payload); err != nil {
				return
			}
		case <-ticker.C:
			_ = c.ws.SetWriteDeadline(time.Now().Add(c.cfg.WriteTimeout))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				if errors.Is(err, websocket.ErrCloseSent) {
					return
				}
				return
			}
		}
	}
}
