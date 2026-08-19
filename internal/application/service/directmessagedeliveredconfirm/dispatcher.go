package directmessagedeliveredconfirm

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

func (s *Service) Dispatch(ctx context.Context, in directmessage.DeliveredConfirmDispatchInput) error {
	if in.SenderID == "" {
		return nil
	}

	deviceIDs, err := s.userDevices.GetOtherUserDeviceIDs(ctx, in.SenderID, in.ReceiverDeviceID)
	if err != nil {
		slog.Warn("direct-message-delivered-confirm: device resolution failed; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "DELIVERED_CONFIRM",
			"sender_id", in.SenderID,
			"last_delivered_msg_id", in.LastDeliveredMsgID,
			"err", err,
		)
		return nil
	}
	if len(deviceIDs) == 0 {
		slog.Debug("direct-message-delivered-confirm: no target devices; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "DELIVERED_CONFIRM",
			"sender_id", in.SenderID,
			"last_delivered_msg_id", in.LastDeliveredMsgID,
		)
		return nil
	}

	payload := deviceevent.DirectMessageDeliveredConfirmPayload{
		ChatID:             in.ChatID,
		LastDeliveredMsgID: in.LastDeliveredMsgID,
		UserID:             in.ReceiverUserID,
		DeviceID:           in.ReceiverDeviceID,
		Status:             string(in.Status),
	}
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(deviceIDs))
	for _, dID := range deviceIDs {
		builders[dID] = func() any { return payload }
	}

	return s.dispatcher.DispatchToDevices(
		ctx,
		deviceIDs,
		deviceevent.EventTypeDirectMessageDeliveredConfirm,
		builders,
		&eventdispatcher.DispatchOptions{
			Transformer:   toDirectMessageDeliveredConfirmWirePayload,
			DeviceUserIDs: eventdispatcher.UniformDeviceUserIDs(deviceIDs, in.SenderID),
		},
	)
}

var _ directmessage.DirectMessageDeliveredConfirmDispatcher = (*Service)(nil)
