// Package localdispatch implements port.LocalSocketDispatcher over the local
// Socket.IO server: it emits to a socket ONLY if that socket lives on this
// node (never cross-node — cross-node is the directed router's job). Socket.IO
// runs with its default in-memory adapter; this dispatcher does the local
// delivery.
package localdispatch

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/routing"
)

// LocalDispatcher wraps the running Socket.IO server.
type LocalDispatcher struct {
	io *socket.Server
}

// New wraps the server.
func New(io *socket.Server) *LocalDispatcher { return &LocalDispatcher{io: io} }

var _ port.LocalSocketDispatcher = (*LocalDispatcher)(nil)

// EmitLocal emits payload to the local socket on the fixed "message" channel.
// found=false means the socket is not connected to this node (report
// SocketGone upstream). Payload is already-serialized JSON, forwarded as a
// json.RawMessage so the client receives the same object shape as before.
func (d *LocalDispatcher) EmitLocal(_ context.Context, socketID routing.SocketID, payload []byte) (bool, error) {
	s, ok := d.io.Of("/", nil).Sockets().Load(socket.SocketId(socketID))
	if !ok {
		return false, nil
	}
	if err := s.Emit(event.MessageChannel, json.RawMessage(payload)); err != nil {
		return true, fmt.Errorf("localdispatch: emit to %s: %w", socketID, err)
	}
	return true, nil
}
