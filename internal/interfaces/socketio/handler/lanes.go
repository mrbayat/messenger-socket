package handler

import (
	"context"

	"github.com/zishang520/socket.io/v2/socket"

	domainsocketio "socket-gateway-service/internal/domain/socketio"
	"socket-gateway-service/internal/interfaces/socketio/lanes"
)

// Lanes configures ordered per-socket event lanes. A nil *Lanes passed to
// Install keeps the library's original dispatch, where every inbound event
// runs on its own goroutine with no ordering.
type Lanes struct {
	Table   lanes.Table
	Config  lanes.Config
	Metrics lanes.Metrics
}

// overloadRetryAfterSec is the retry_after sent when a lane is full.
const overloadRetryAfterSec = 1

// attachLanes routes every inbound event of s through a gated lane set.
// The caller must Open the set once the socket's middlewares and
// listeners are installed, and Close it on disconnect.
func attachLanes(s *socket.Socket, socketID string, cfg *Lanes, errResponder domainsocketio.SocketErrorResponder) *lanes.Set {
	disconnect := func() { s.Disconnect(true) }
	set := lanes.NewSet(context.Background(), cfg.Config, lanes.Options{
		ID:              socketID,
		Metrics:         cfg.Metrics,
		OnOverflowLimit: disconnect,
		OnAbandonLimit:  disconnect,
	})
	s.SetEventRouter(func(s *socket.Socket, args []any) {
		var name string
		if len(args) > 0 {
			name, _ = args[0].(string)
		}
		set.Enqueue(cfg.Table.LaneFor(name), lanes.Event{
			Name: name,
			Run: func(ctx context.Context) {
				// Handlers keep their own context.Background(); ctx only
				// skips events whose socket closed while they waited.
				if ctx.Err() == nil {
					s.RunEvent(args)
				}
			},
			Reject: func(res lanes.Result) {
				if res == lanes.Overflow {
					ackOverloaded(args)
				}
			},
			OnPanic: func() {
				_ = errResponder.EmitInternalError(context.Background(), socketID)
			},
		})
	})
	return set
}

// ackOverloaded answers the event's ack, if it carried one, so a client
// using emitWithAck is not left waiting. The library appends the ack as
// the last argument.
func ackOverloaded(args []any) {
	if len(args) == 0 {
		return
	}
	if ack, ok := args[len(args)-1].(socket.Ack); ok {
		ack([]any{map[string]any{
			"error":       "overloaded",
			"retry_after": overloadRetryAfterSec,
		}}, nil)
	}
}
