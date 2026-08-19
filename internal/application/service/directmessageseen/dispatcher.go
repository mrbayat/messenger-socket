package directmessageseen

import (
	"context"
	"log/slog"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
)

type Service struct {
	dispatcher  *eventdispatcher.Service
	userDevices userdevicequery.UserDeviceQueryService
}

func NewService(
	dispatcher *eventdispatcher.Service,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{dispatcher: dispatcher, userDevices: userDevices}
}

func (s *Service) Dispatch(ctx context.Context, in directmessage.SeenDispatchInput) error {
	if in.SenderID == "" {
		return nil
	}

	deviceIDs, err := s.userDevices.GetOtherUserDeviceIDs(ctx, in.SenderID, in.ReceiverDeviceID)
	if err != nil {
		slog.Warn("direct-message-seen: device resolution failed; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", in.SenderID,
			"last_seen_msg_id", in.LastSeenMsgID,
			"err", err,
		)
		return nil
	}
	if len(deviceIDs) == 0 {
		slog.Debug("direct-message-seen: no target devices; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", in.SenderID,
			"last_seen_msg_id", in.LastSeenMsgID,
		)
		return nil
	}

	payload := deviceevent.DirectMessageSeenPayload{
		ChatID:        in.ChatID,
		LastSeenMsgID: in.LastSeenMsgID,
	}
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(deviceIDs))
	for _, dID := range deviceIDs {
		builders[dID] = func() any { return payload }
	}

	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageSeen,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageSeenWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.SenderID),
		},
	)
}

var _ directmessage.DirectMessageSeenDispatcher = (*Service)(nil)
