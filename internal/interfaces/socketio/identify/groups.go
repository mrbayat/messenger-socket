package identify

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
)

// syncUserGroups runs the same version-gated list flow as group:list,
// off the IDENTIFY hot path. On success it emits group:list:ack
// (unchanged → synced false and groups null; otherwise synced true
// plus the full list and server version).
// Failures are logged and swallowed — the next IDENTIFY retries.
func (h *Handler) syncUserGroups(ctx context.Context, socketID, userID, clientVersion string) {
	serverVersion, err := h.groups.GetUserGroupsVersion(ctx, userID)
	if err != nil {
		slog.WarnContext(ctx, "identify: GetUserGroupsVersion failed",
			slog.String("user_id", userID),
			slog.Any("err", err),
			logkit.Component("identify"),
		)
		return
	}

	var ackData groupmessaging.UserGroupsAckData
	if clientVersion != "" && clientVersion == serverVersion {
		ackData = groupmessaging.ToUserGroupsAckDataUnchanged(serverVersion)
	} else {
		groups, listErr := h.groups.ListUserGroups(ctx, userID)
		if listErr != nil {
			slog.WarnContext(ctx, "identify: ListUserGroups failed",
				slog.String("user_id", userID),
				slog.Any("err", listErr),
				logkit.Component("identify"),
			)
			return
		}
		ackData = groupmessaging.ToUserGroupsAckData(serverVersion, groups)
	}

	ack := response.Success(event.ListUserGroupsAck, ackData)
	if emitErr := h.dispatch.EmitLocal(ctx, socketID, ack); emitErr != nil {
		slog.WarnContext(ctx, "identify: group:list:ack emit failed",
			slog.String("socket_id", socketID),
			slog.String("user_id", userID),
			slog.Any("err", emitErr),
			logkit.Component("identify"),
		)
	}
}
