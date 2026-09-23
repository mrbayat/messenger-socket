// Package syncdevice holds helpers shared by the sync-device socket
// handlers (bootstrap request/accept/batch/… and DEVICE_SYNC_NEXT).
package syncdevice

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/event"
)

type cancelledData struct {
	SessionID string `json:"sessionId"`
}

func cancelledFrame(sessionID string) any {
	return response.Success(event.SyncDeviceBootstrapCancelled, cancelledData{SessionID: sessionID})
}

// EmitCancelledToSocket sends sync:device:bootstrap:cancelled
// {sessionId} to the originating socket. Best-effort: emit failures
// are logged and swallowed.
func EmitCancelledToSocket(ctx context.Context, dispatch dispatcher.Dispatcher, socketID, sessionID string) {
	if err := dispatch.EmitLocal(ctx, socketID, cancelledFrame(sessionID)); err != nil {
		slog.Warn("sync bootstrap: cancelled emit failed",
			"socket_id", socketID, "session_id", sessionID, "err", err)
	}
}

// EmitCancelledToWebAndSocket sends sync:device:bootstrap:cancelled
// {sessionId} to the originating socket and to the requesting web
// device. Empty userID or webDeviceID skips the web hop. Best-effort.
func EmitCancelledToWebAndSocket(ctx context.Context, dispatch dispatcher.Dispatcher, socketID, userID, webDeviceID, sessionID string) {
	EmitCancelledToSocket(ctx, dispatch, socketID, sessionID)
	if userID == "" || webDeviceID == "" {
		return
	}
	if err := dispatch.RouteToDevice(ctx, userID, webDeviceID, cancelledFrame(sessionID)); err != nil {
		slog.Warn("sync bootstrap: cancelled notify web failed",
			"socket_id", socketID, "session_id", sessionID, "web_device_id", webDeviceID, "err", err)
	}
}
