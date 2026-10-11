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

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"
	"go.opentelemetry.io/otel/codes"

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

// wireEventName extracts the logical event name from the standard
// ResponsePayload envelope ({"event":"..."}). Falls back to the Socket.IO
// channel name when the payload is not that shape. Does not log or retain
// message content.
func wireEventName(payload []byte) string {
	return event.NameFromPayload(payload)
}

// deliveryEventName returns the telemetry label for one emit. A name
// supplied by the sender is used as-is; only an empty one (legacy envelope,
// or a producer that did not know it) costs a decode of payload.
func deliveryEventName(eventName string, payload []byte) string {
	if eventName != "" {
		return eventName
	}
	return wireEventName(payload)
}

// EmitLocal emits payload to the local socket on the fixed "message" channel.
// found=false means the socket is not connected to this node (report
// SocketGone upstream). Payload is already-serialized JSON, forwarded as a
// json.RawMessage so the client receives the same object shape as before.
// eventName only labels the delivery span and metric.
func (d *LocalDispatcher) EmitLocal(ctx context.Context, socketID routing.SocketID, eventName string, payload []byte) (bool, error) {
	s, ok := d.io.Of("/", nil).Sockets().Load(socket.SocketId(socketID))
	if !ok {
		return false, nil
	}

	eventName = deliveryEventName(eventName, payload)
	opts := []wskit.SpanOption{wskit.WithConnectionID(socketID.String())}
	if uid := port.DeliveryUserIDFromContext(ctx); uid != "" {
		opts = append(opts, wskit.WithUserID(uid))
	}
	_, span := wskit.StartDelivery(ctx, eventName, opts...)
	defer span.End()

	if err := s.Emit(event.MessageChannel, json.RawMessage(payload)); err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return true, fmt.Errorf("localdispatch: emit to %s: %w", socketID, err)
	}
	return true, nil
}
