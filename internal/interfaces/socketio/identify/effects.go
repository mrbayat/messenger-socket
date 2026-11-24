package identify

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/presence"
)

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
