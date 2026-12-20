// Package syncdevicebootstrapaccepted is the Socket.IO event handler
// for sync:device:bootstrap:accepted — the PRIMARY (mobile) device's
// acceptance of a bootstrap request (Bootstrap Sync — Phase 4).
//
// It advances the bootstrap session pending → in_progress via
// port.DeviceSyncClient (device-sync-service) and, on every successful
// accept:
//   - emits sync:device:bootstrap:start_transfer back to the accepting
//     socket (the primary) instructing it to begin the batch transfer
//   - emits sync:device:bootstrap:accepted to the requesting web device
//     so it can render accepted state (sessionId, primaryDeviceId,
//     nextBatchIndex, totalBatches)
//
// Rejection paths emit sync:device:bootstrap:cancelled {sessionId}:
//   - invalid payload / missing socket session → sender socket only
//   - any service rejection or failure → sender socket and the
//     requesting web device (payload.targetDeviceId)
//
// Transport responsibilities only: decode + validate the payload
// ({sessionId, targetDeviceId, chatsCount} — chatsCount is a REQUIRED
// non-negative integer), read the CALLER's deviceId from the
// authenticated socket session (never the payload), delegate, and emit.
// The validated chatsCount is forwarded to device-sync-service, which
// persists it onto the session and derives totalBatches =
// ceil(chatsCount / chats_batch_size). All authorization, the
// batch-count math, and the pending-only / idempotency rules live in
// the service. The scope and estimatedDuration advertised to clients
// come from the gateway's own config, never from the service response.
//
// Auth-gated like every inbound event after IDENTIFY.
package syncdevicebootstrapaccepted

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/wskit"
	"github.com/zishang520/socket.io/v2/socket"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/devicesync"
	"socket-gateway-service/internal/domain/event"
	domainsocketio "socket-gateway-service/internal/domain/socketio"
	socketiohandler "socket-gateway-service/internal/interfaces/socketio/handler"
	syncdevicehandler "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice"
	syncdevicerequestbootstrap "socket-gateway-service/internal/interfaces/socketio/handler/syncdevice/syncdevicerequestbootstrap"
)

// scopeModeRecentPerChat is the fixed sync-scope mode advertised in the
// start_transfer frame. Mirrors the request-bootstrap handler.
const scopeModeRecentPerChat = "recent_per_chat"

// Handler implements handler.Registrar for sync:device:bootstrap:accepted.
type Handler struct {
	deviceSync           port.DeviceSyncClient
	dispatch             dispatcher.Dispatcher
	errors               domainsocketio.SocketErrorResponder
	sessions             socketsession.SocketSessionStore
	lastMessageCount     syncdevicerequestbootstrap.ScopeLastMessageCount
	secondsPerBatch      EstimatedSecondsPerBatch
	estimatedDurationMax EstimatedDurationMax
}

// NewHandler wires the handler. errors is used by the WithErrorRecovery
// wrapper for panic safety. The chats batch size is NOT injected here —
// the service snapshots it onto the session, and the handler echoes that
// persisted value (sess.ChatsBatchSize) so the client is told exactly
// what was stored.
func NewHandler(
	deviceSync port.DeviceSyncClient,
	dispatch dispatcher.Dispatcher,
	errors domainsocketio.SocketErrorResponder,
	sessions socketsession.SocketSessionStore,
	lastMessageCount syncdevicerequestbootstrap.ScopeLastMessageCount,
	secondsPerBatch EstimatedSecondsPerBatch,
	estimatedDurationMax EstimatedDurationMax,
) *Handler {
	return &Handler{
		deviceSync:           deviceSync,
		dispatch:             dispatch,
		errors:               errors,
		sessions:             sessions,
		lastMessageCount:     lastMessageCount,
		secondsPerBatch:      secondsPerBatch,
		estimatedDurationMax: estimatedDurationMax,
	}
}

// Event returns the event-name constant this handler binds to.
func (Handler) Event() string { return event.SyncDeviceBootstrapAccepted }

// Bind installs the listener on s. WithErrorRecovery is kept for panic
// safety / consistency with every other handler; unauthorized and
// invalid-payload paths still return nil (no error frame).
func (h *Handler) Bind(s *socket.Socket) {
	socketID := string(s.Id())
	wrapped := socketiohandler.WithErrorRecovery(h.handle, h.errors, h.Event())
	s.On(h.Event(), func(args ...any) {
		if session, ok := h.sessions.Get(socketID); ok && session.UserID != "" {
			_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
				return wrapped(ctx, socketID, args)
			}, wskit.WithConnectionID(socketID), wskit.WithUserID(session.UserID))
			return
		}
		_ = wskit.HandleInbound(context.Background(), h.Event(), func(ctx context.Context) error {
			return wrapped(ctx, socketID, args)
		}, wskit.WithConnectionID(socketID))
	})
}

// handle decodes the payload, resolves the caller's authenticated
// device, delegates the transition, and emits start_transfer back to
// the accepting socket on a successful accept. Failure paths emit
// cancelled and still return nil.
func (h *Handler) handle(ctx context.Context, socketID string, args []any) error {
	payload, ok := decode(args)
	if !ok {
		slog.Warn("sync bootstrap:accepted: invalid payload; ignoring",
			"socket_id", socketID)
		return nil
	}
	if err := payload.validate(); err != nil {
		fmt.Println("1111111111", err)
		slog.Warn("sync bootstrap:accepted: invalid payload; ignoring",
			"socket_id", socketID,
			"err", err)
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}

	session, ok := h.sessions.Get(socketID)
	if !ok {
		syncdevicehandler.EmitCancelledToSocket(ctx, h.dispatch, socketID, payload.SessionID)
		return nil
	}

	// The caller's deviceId comes from the AUTHENTICATED socket session,
	// never the payload — the service enforces caller == primaryDeviceId.
	// chatsCount is validated non-nil, non-negative and within int32
	// above, so the deref and the conversion are safe.
	resp, err := h.deviceSync.AcceptBootstrap(ctx, devicesync.AcceptBootstrapRequest{
		SessionID:      payload.SessionID,
		TargetDeviceID: payload.TargetDeviceID,
		CallerDeviceID: session.DeviceID,
		ChatsCount:     int32(*payload.ChatsCount),
	})
	if err != nil {
		slog.Warn("sync bootstrap:accepted: accept failed",
			"socket_id", socketID, "target_device_id", payload.TargetDeviceID, "err", err)
		syncdevicehandler.EmitCancelledToWebAndSocket(ctx, h.dispatch, socketID, session.UserID, payload.TargetDeviceID, payload.SessionID)
		return nil
	}
	sess := resp.Session
	// Tell the accepting (primary) device to begin the batch transfer.
	// Best-effort: a dropped socket is logged, not surfaced.
	frame := response.Success(event.SyncDeviceBootstrapStartTransfer, startTransferData{
		SessionID:      sess.SessionID,
		TargetDeviceID: sess.DeviceID,
		Status:         sess.Status,
		NextBatchIndex: int(sess.NextBatchIndex),
		// totalBatches and chatsBatchSize both come from the session the
		// service just persisted — the client is told exactly what was
		// stored, and splits its chats with the same batch size the
		// server counted with.
		TotalBatches:   int(sess.TotalBatches),
		ChatsBatchSize: int(sess.ChatsBatchSize),
		Scope: bootstrapScope{
			Mode:             scopeModeRecentPerChat,
			LastMessageCount: int(h.lastMessageCount),
		},
	})
	if err := h.dispatch.EmitLocal(ctx, socketID, frame); err != nil {
		slog.Warn("sync bootstrap:accepted: start_transfer emit failed",
			"socket_id", socketID, "session_id", sess.SessionID, "err", err)
	}

	h.notifyWebDevice(ctx, sess)
	return nil
}

// notifyWebDevice emits sync:device:bootstrap:accepted to the
// requesting web device (sess.DeviceID) so it knows the primary
// accepted. Best-effort: a notify failure is logged and swallowed.
func (h *Handler) notifyWebDevice(ctx context.Context, sess devicesync.Session) {
	slog.Info("sync bootstrap:accepted: routing accepted to web device",
		"session_id", sess.SessionID,
		"user_id", sess.UserID,
		"web_device_id", sess.DeviceID,
		"primary_device_id", sess.PrimaryDeviceID)
	frame := response.Success(event.SyncDeviceBootstrapAccepted, acceptedNotifyData{
		SessionID:         sess.SessionID,
		PrimaryDeviceID:   sess.PrimaryDeviceID,
		NextBatchIndex:    int(sess.NextBatchIndex),
		TotalBatches:      int(sess.TotalBatches),
		EstimatedDuration: h.estimatedDuration(int(sess.TotalBatches)),
	})
	if err := h.dispatch.RouteToDevice(ctx, sess.UserID, sess.DeviceID, frame); err != nil {
		slog.Warn("sync bootstrap:accepted: notify web device failed (best-effort)",
			"session_id", sess.SessionID,
			"web_device_id", sess.DeviceID,
			"err", err)
	}
}

func (h *Handler) estimatedDuration(totalBatches int) float64 {
	d := float64(totalBatches) * float64(h.secondsPerBatch)
	max := float64(h.estimatedDurationMax)
	if max > 0 && d > max {
		return max
	}
	return d
}

// decode pulls args[0] and unmarshals it into the payload. Empty args
// is a decode failure. Supports the JSON object, string, and []byte
// argument shapes the socket library may deliver — same flexible decode
// as the other inbound handlers.
func decode(args []any) (acceptedPayload, bool) {
	var p acceptedPayload
	if len(args) == 0 || args[0] == nil {
		return p, false
	}
	switch v := args[0].(type) {
	case string:
		if err := json.Unmarshal([]byte(v), &p); err != nil {
			return p, false
		}
		return p, true
	case []byte:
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
