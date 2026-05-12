// Package directmessagesend contains the Socket.IO event handler
// for DIRECT_MESSAGE_SEND. In this phase the handler is the
// validation gate only — decode the payload, call the validator,
// emit a structured ValidationErrorResponse on failure, return
// nil-no-emit on success. Business processing (outbox + fan-out)
// lands in a future phase and will plug in here after the
// nil-success branch.
package directmessagesend

import (
	"context"
	"encoding/json"

	"github.com/zishang520/socket.io/v2/socket"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/chat/directmessage"
	"github.com/matfa/api-gateway-websocket/internal/domain/event"
)

// statusError is the wire value placed in
// ValidationErrorResponse.Status. Kept as a package-private
// constant so the literal is in one place — the spec is explicit
// that the value is lowercase "error" and case-sensitive.
const statusError = "error"

// Handler implements handler.Registrar for DIRECT_MESSAGE_SEND.
// Stateless beyond its two injected dependencies.
type Handler struct {
	validator directmessage.DirectMessageSendValidator
	emit      port.Emitter
}

// NewHandler wires the handler from its dependencies.
func NewHandler(validator directmessage.DirectMessageSendValidator, emit port.Emitter) *Handler {
	return &Handler{
		validator: validator,
		emit:      emit,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.DirectMessageSend }

// Bind installs the listener on s. Captures socketID at bind time
// so the per-event closure stays minimal.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	s.On(h.Event(), func(args ...any) {
		ctx := context.Background()

		payload, decodeOK := decode(args)
		if !decodeOK {
			// Could not unmarshal into the DTO at all — surface a
			// single structural error rather than a stack of
			// field-level "required" failures (those would be
			// misleading; the bytes were never parseable).
			h.emitError(ctx, socketID, []directmessage.ValidationError{{
				Field:   "payload",
				Code:    directmessage.ErrCodeInvalidStruct,
				Message: "could not decode payload",
			}})
			return
		}

		errs := h.validator.Validate(payload)
		if len(errs) > 0 {
			h.emitError(ctx, socketID, errs)
			return
		}

		// TODO(observability): increment a "validated" counter.
		// Business pipeline (outbox + fan-out) hooks in HERE in a
		// future phase. For this phase, success is a no-op: return
		// nil, emit nothing, do nothing further.
	})
}

// emitError sends the structured ValidationErrorResponse straight
// to the originating socket. The response shape is intentionally
// distinct from the project's standard ResponsePayload[T] envelope
// — DIRECT_MESSAGE_SEND's spec requires errors[] at the wire's top
// level, not nested inside data. Documented in
// directmessage.ValidationErrorResponse's doc comment.
//
// Errors from EmitToSocket are intentionally swallowed: this is a
// best-effort notify-the-sender path; if the socket has gone away
// there is no point retrying.
func (h *Handler) emitError(ctx context.Context, socketID string, errs []directmessage.ValidationError) {
	resp := directmessage.ValidationErrorResponse{
		Event:  event.DirectMessageSend,
		Status: statusError,
		Errors: errs,
	}
	_ = h.emit.EmitToSocket(ctx, socketID, resp)
}

// decode pulls the first event argument out of Socket.IO's
// variadic args and unmarshals it into the DTO. Matches the
// round-trip-through-json pattern used by every other handler in
// this codebase. Returns false on any decode failure so the caller
// surfaces a single structural error rather than partial state.
func decode(args []any) (directmessage.DirectChatMessagePayload, bool) {
	var p directmessage.DirectChatMessagePayload
	if len(args) == 0 {
		return p, false
	}
	raw, err := json.Marshal(args[0])
	if err != nil {
		return p, false
	}
	if err := json.Unmarshal(raw, &p); err != nil {
		return p, false
	}
	return p, true
}
