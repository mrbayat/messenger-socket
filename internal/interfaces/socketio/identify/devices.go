package identify

import (
	"context"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/service/userdevicequery"
)

// fetchOtherDevices returns the user's other device ids for IDENTIFY_ACK;
// never nil. A failure degrades to [] — the list is informational.
//
// The query fails only on a Redis-transport error (gRPC failures and
// device-less users already resolve to []), and even then a session
// that is already established deserves to complete its IDENTIFY. On a
// cache miss the query hydrates the device cache as a side effect.
func fetchOtherDevices(ctx context.Context, q userdevicequery.UserDeviceQueryService, userID, deviceID string) []string {
	v, err := q.GetOtherUserDeviceIDs(ctx, userID, deviceID)
	if err != nil {
		slog.WarnContext(ctx, "identify: device list fetch failed; degrading IDENTIFY_ACK to empty devices",
			slog.String("user_id", userID),
			slog.String("device_id", deviceID),
			slog.Any("err", err),
			logkit.Component("identify"),
		)
		return []string{}
	}
	if v == nil {
		return []string{}
	}
	return v
}
