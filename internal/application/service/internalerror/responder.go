// Package internalerror is the application-layer implementation of
// socketio.InternalErrorResponder. Composes the existing single-socket
// emit primitive (port.Emitter.EmitToSocket) so the recovery wrapper
// doesn't need to know anything about Socket.IO envelope construction.
//
// Onion: depends only on the application Emitter port and the domain
// socketio package. No infrastructure imports.
package internalerror

import (
	"context"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
	domainsocketio "github.com/matfa/api-gateway-websocket/internal/domain/socketio"
)

// Service implements socketio.InternalErrorResponder. Stateless once
// constructed; safe for concurrent use across goroutines.
type Service struct {
	emit port.Emitter
}

// NewService wires the responder from the existing Emitter port.
// Returns the concrete type so Wire can bind it to the domain
// interface via wire.Bind.
func NewService(emit port.Emitter) *Service {
	return &Service{emit: emit}
}

// EmitInternalError constructs the empty INTERNAL_SERVER_ERROR
// envelope and emits it to the single named socket via
// port.Emitter.EmitToSocket. The envelope shape is fixed by the
// domain contract: no information leaks; the body is `{}`.
//
// Errors from EmitToSocket are returned for upstream logging — the
// recovery wrapper logs them as a secondary failure but does NOT
// re-recover (compounding the failure helps nobody).
func (s *Service) EmitInternalError(ctx context.Context, socketID string) error {
	return s.emit.EmitToSocket(ctx, socketID, domainsocketio.InternalErrorEnvelope{
		Event:  event.InternalServerError,
		Status: "error",
		Data:   domainsocketio.InternalServerErrorEvent{},
	})
}

// Compile-time assertion that Service satisfies the domain
// interface. Catches accidental interface drift at build time.
var _ domainsocketio.InternalErrorResponder = (*Service)(nil)
