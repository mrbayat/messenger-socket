// Package directmessageseen is the application-layer implementation
// of directmessage.DirectMessageSeenDispatcher. It fans the
// first-seen broadcast out to the ORIGINAL SENDER's devices via
// the Phase 1-3 device-event substrate.
//
// MIGRATED FROM the legacy direct room.UserPersonal(senderID)
// broadcast that DIRECT_MESSAGE_SEEN_ACK used to do inline. The
// two existing wire fields (chatId + messageId) are preserved
// verbatim; only deviceEventSeq is added inside `data`. Same outer
// {event, status, data} envelope. Wire event name unchanged
// (DIRECT_MESSAGE_SEEN — the unsuffixed name per cross-platform
// spec asymmetry vs DELIVERED_CONFIRM).
//
// SUBSTRATE PIPELINE (owned by eventdispatcher.Service):
//   - Per-device device_seq via Redis INCR pipeline (one round-trip
//     for N devices).
//   - Kafka publish to device-event-store (key=deviceID) for
//     Cassandra persistence — source of truth for offline replay.
//   - Per-device emit to deviceevent.DeviceRoom(deviceID).
//
// DEVICE RESOLUTION: GetOtherUserDeviceIDs(senderID, receiverDeviceID).
// Cross-user case (normal): exclusion no-op, all sender devices
// targeted. Self-message case (sender == receiver): receiver's
// deviceID excluded so the originator doesn't echo the seen back
// to itself.
//
// Fire-and-forget: returns nil for every handled outcome. The
// SEEN_ACK handler MUST NOT break on broadcast failure (best-effort
// sender-side UI sync).
//
// Sibling of directmessagedeliveredconfirm.Service — same shape,
// minimal payload divergence (SEEN carries only chatId + messageId
// per cross-platform spec; DELIVERED_CONFIRM carries the full
// {userId, deviceId, status} set in addition).
package directmessageseen

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/pkg/logger"
)

// Service implements directmessage.DirectMessageSeenDispatcher on
// top of the substrate's EventDispatcher and the project's
// UserDeviceQueryService for sender-device resolution.
type Service struct {
	dispatcher  *eventdispatcher.Service
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires the dispatcher from its two dependencies. Both
// already exist in the DI graph; no new infrastructure is added by
// this migration.
func NewService(
	dispatcher *eventdispatcher.Service,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{dispatcher: dispatcher, userDevices: userDevices}
}

// Dispatch fans the first-seen broadcast out to the sender's
// devices via the substrate. Returns nil for every handled outcome
// — never propagates errors that would break the SEEN_ACK handler.
//
// Mirrors directmessagedeliveredconfirm.Service.Dispatch — see its
// doc for the per-step rationale. The only divergence is the
// payload field set (SEEN's is minimal: chatId + messageId).
func (s *Service) Dispatch(ctx context.Context, in directmessage.SeenDispatchInput) error {
	if in.SenderID == "" {
		return nil
	}

	deviceIDs, err := s.userDevices.GetOtherUserDeviceIDs(ctx, in.SenderID, in.ReceiverDeviceID)
	if err != nil {
		logger.Warn("direct-message-seen: device resolution failed; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", in.SenderID,
			"message_count", len(in.MessageIDs),
			"err", err,
		)
		return nil
	}
	if len(deviceIDs) == 0 {
		logger.Debug("direct-message-seen: no target devices; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "SEEN",
			"sender_id", in.SenderID,
			"message_count", len(in.MessageIDs),
		)
		return nil
	}

	// Same payload for every sender device. The builder closure
	// returns by value, so all per-device goroutines inside
	// DispatchToDevices see an independent copy — no shared-mutable-
	// state hazard.
	payload := deviceevent.DirectMessageSeenPayload{
		ChatID:     in.ChatID,
		MessageIDs: in.MessageIDs,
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

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageSeenDispatcher = (*Service)(nil)
