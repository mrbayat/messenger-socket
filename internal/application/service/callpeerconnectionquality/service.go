// Package callpeerconnectionquality is the application-layer fan-out
// for CALL_PEER_CONNECTION_QUALITY. The mediaevent NATS handler
// translates producer.quality.degraded / recovered into a domain
// quality status and calls FanOut; this package owns Redis membership
// lookup and directed RouteToDevice delivery.
//
// Onion: depends on CallStateStore, Dispatcher, and domain types.
// NATS subject names never reach this package.
package callpeerconnectionquality

import (
	"context"
	"log/slog"
	"strings"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/event"
)

const component = "call-peer-connection-quality"

// Service is the canonical call.PeerConnectionQualityFanOut
// implementation.
type Service struct {
	callState call.CallStateStore
	dispatch  dispatcher.Dispatcher
}

// NewService wires the fan-out from the call membership store and
// the directed-routing facade.
func NewService(callState call.CallStateStore, dispatch dispatcher.Dispatcher) *Service {
	return &Service{callState: callState, dispatch: dispatch}
}

// FanOut lists other call members (excluding deviceID) and routes
// CALL_PEER_CONNECTION_QUALITY to each. Empty ids, Redis failure, or
// an empty member list drop the event after a log — never an error
// return, never a panic.
func (s *Service) FanOut(ctx context.Context, callRoomID, deviceID string, status call.PeerConnectionQuality) {
	roomID := strings.TrimSpace(callRoomID)
	peerDeviceID := strings.TrimSpace(deviceID)
	if roomID == "" || peerDeviceID == "" {
		slog.WarnContext(ctx, "peer connection quality fan-out missing roomId or deviceId; dropping",
			slog.String("call_room_id", callRoomID),
			slog.String("device_id", deviceID),
			slog.String("quality", string(status)),
			logkit.Component(component),
		)
		return
	}

	members, err := s.callState.ListCallMembers(ctx, roomID, peerDeviceID)
	if err != nil {
		slog.WarnContext(ctx, "peer connection quality fan-out: ListCallMembers failed; dropping",
			slog.String("call_room_id", roomID),
			slog.String("device_id", peerDeviceID),
			slog.String("quality", string(status)),
			slog.Any("error", err),
			logkit.Component(component),
		)
		return
	}
	if len(members) == 0 {
		slog.DebugContext(ctx, "peer connection quality fan-out: no other members; nothing to emit",
			slog.String("call_room_id", roomID),
			slog.String("device_id", peerDeviceID),
			slog.String("quality", string(status)),
			logkit.Component(component),
		)
		return
	}

	msg := response.Success(event.CallPeerConnectionQuality, call.PeerConnectionQualityData{
		CallRoomID: roomID,
		DeviceID:   peerDeviceID,
		Status:     status,
	})
	for _, m := range members {
		if err := s.dispatch.RouteToDevice(ctx, m.UserID, m.DeviceID, msg); err != nil {
			slog.WarnContext(ctx, "peer connection quality fan-out: route to member failed; continuing",
				slog.String("call_room_id", roomID),
				slog.String("device_id", peerDeviceID),
				slog.String("quality", string(status)),
				slog.String("member_user_id", m.UserID),
				slog.String("member_device_id", m.DeviceID),
				slog.Any("error", err),
				logkit.Component(component),
			)
		}
	}
}

var _ call.PeerConnectionQualityFanOut = (*Service)(nil)
