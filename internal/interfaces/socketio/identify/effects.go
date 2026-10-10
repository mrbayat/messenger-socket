package identify

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
)

// trackAdminDevice records the device a mobile (admin) session is
// connected on in the admin-online-device key (SET with a 30-minute
// TTL). Non-mobile sessions do zero extra Redis work. Fire-and-forget
// so it never delays IDENTIFY_ACK; the disconnect handler clears the
// key on a graceful close and the TTL reaps it on an ungraceful one.
func (h *Handler) trackAdminDevice(session socketsession.UserSessionData) {
	if !socketsession.IsMobile(session.Role) {
		return
	}
	userID, deviceID := session.UserID, session.DeviceID
	h.async.Run(func(taskCtx context.Context) {
		if err := h.adminDevices.Track(taskCtx, userID, deviceID); err != nil {
			slog.WarnContext(taskCtx, "identify: admin Track failed (best-effort; fire-and-forget)",
				slog.String("user_id", userID),
				slog.String("device_id", deviceID),
				slog.Any("err", err),
				logkit.Component("identify"),
			)
		}
	})
}

// publishDeviceOnline tells the presence service the device is online.
// It runs inline, after the ACK, because the publish is local/buffered;
// a failure is logged and swallowed — the client's next foreground
// HEARTBEAT / app:state retries naturally.
func (h *Handler) publishDeviceOnline(ctx context.Context, session socketsession.UserSessionData) {
	payload, err := json.Marshal(presence.DeviceOnline{
		UserID:   session.UserID,
		DeviceID: session.DeviceID,
		Platform: session.Platform,
	})
	if err != nil {
		slog.WarnContext(ctx, "identify: marshal device-online failed",
			slog.String("user_id", session.UserID),
			slog.String("device_id", session.DeviceID),
			slog.Any("err", err),
			logkit.Component("identify"),
		)
		return
	}
	if err := h.publisher.Publish(ctx, string(h.onlineSubject), payload); err != nil {
		slog.WarnContext(ctx, "identify: nats device-online publish failed",
			slog.String("subject", string(h.onlineSubject)),
			slog.String("user_id", session.UserID),
			slog.String("device_id", session.DeviceID),
			slog.Any("err", err),
			logkit.Component("identify"),
		)
	}
}
