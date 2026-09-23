// Package resumeaccesstoken is the Socket.IO event handler for
// auth:access-token:resume. It decodes the inbound { accessToken }
// payload, delegates the validation + session-expiry update to the
// resume use case, and maps the categorical domain errors onto the
// standardized socket error envelopes.
//
// Authorization / trust boundary lives ENTIRELY in the use case + the
// JWT verifier: this handler never inspects claims or roles from the
// client payload beyond forwarding the raw token string.
//
// Auth-middleware bypass: this event is allow-listed in the per-event
// auth guard (handler.Install's authBypassEvents) because its whole
// purpose is to recover a socket whose token may have expired past the
// grace window — the guard would otherwise disconnect it before this
// handler runs. Safety is preserved because the use case re-validates
// the token and its ownership against the stored session.
package resumeaccesstoken

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	resumeuc "socket-gateway-service/internal/application/usecase/resumeaccesstoken"
	"socket-gateway-service/internal/domain/auth"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
)

// resumePayload is the inbound wire shape: { "accessToken": "<JWT>" }.
type resumePayload struct {
	AccessToken string `json:"accessToken"`
}

// Handler implements socketiohandler.Registrar for AccessTokenResume.
type Handler struct {
	uc     *resumeuc.UseCase
	errors domainsocketio.SocketErrorResponder
}

// NewHandler wires the handler from the use case and the error responder.
func NewHandler(uc *resumeuc.UseCase, errs domainsocketio.SocketErrorResponder) *Handler {
	return &Handler{uc: uc, errors: errs}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.AccessTokenResume }

// Bind installs the listener on s, wrapped by WithErrorRecovery so a
// panic / unexpected non-nil return surfaces as INTERNAL_SERVER_ERROR.
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

// handle decodes the payload and runs the resume use case.
//
// Returns nil for every HANDLED outcome (success or a categorical
// validation failure whose envelope was already emitted); returns
// non-nil ONLY for genuinely unexpected failures so WithErrorRecovery
// emits INTERNAL_SERVER_ERROR.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, ok := decodeResumePayload(args)
	if !ok || payload.AccessToken == "" {
		// Malformed request (no/invalid body, or empty token) — the
		// client sent something structurally wrong.
		_ = h.errors.EmitBadRequest(ctx, socketID)
		return nil
	}

	err := h.uc.Resume(ctx, socketID, payload.AccessToken)
	switch {
	case err == nil:
		// Session expiry synced to the fresh token. No wire ack is part
		// of the contract — subsequent events simply pass the guard
		// again. Logged for observability.
		slog.Info("access-token resume: session resumed", "socket_id", socketID)
		return nil

	case errors.Is(err, auth.ErrInvalidToken),
		errors.Is(err, auth.ErrTokenOwnershipMismatch),
		errors.Is(err, auth.ErrNotMobileUser),
		errors.Is(err, auth.ErrNoSession):
		// All auth/authorization failures collapse to ACCESS_DENIED —
		// the client never learns which specific check failed (no
		// detail leakage). The socket is NOT disconnected here: the
		// client may retry resume with a correct token; if it never
		// does, the next real event trips the per-event guard.
		slog.Info("access-token resume: denied", "socket_id", socketID, "reason", err)
		_ = h.errors.EmitAccessDenied(ctx, socketID)
		return nil

	default:
		// Unexpected — surface as INTERNAL_SERVER_ERROR via the wrapper.
		return err
	}
}

// decodeResumePayload parses args[0] into resumePayload. Handles the
// three shapes the Socket.IO layer can deliver (string, []byte, or a
// decoded map), mirroring the identify handler's decode discipline.
// Missing/empty args is NOT a valid resume (the token is required) →
// returns (zero, false).
func decodeResumePayload(args []any) (resumePayload, bool) {
	var p resumePayload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if v == "" {
			return p, false
		}
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
		if len(v) == 0 {
			return p, false
		}
		if err := json.Unmarshal(v, &p); err != nil {
			return p, false
		}
		return p, true
	default:
		raw, err := json.Marshal(v)
		if err != nil {
			return p, false
		}
		if err := json.Unmarshal(raw, &p); err != nil {
			return p, false
		}
		return p, true
	}
}
