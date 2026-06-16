// Package directmessagedeliveredconfirm is the application-layer
// implementation of
// directmessage.DirectMessageDeliveredConfirmDispatcher. It fans the
// first-delivery confirmation out to the ORIGINAL SENDER's devices
// via the Phase 1-3 device-event substrate.
//
// MIGRATED FROM the legacy direct room.UserPersonal(senderID)
// broadcast that DIRECT_MESSAGE_DELIVERED_ACK used to do inline.
// Same wire field set preserved (chatId / messageId / userId /
// deviceId / status); only deviceEventSeq is added inside `data`.
// Same outer {event, status, data} envelope.
//
// SUBSTRATE PIPELINE (owned by eventdispatcher.Service):
//
//   - Per-device device_seq allocation via Redis INCR pipeline (one
//     round-trip for N devices).
//   - Kafka publish to device-event-store (key=deviceID for partition
//     affinity) for Cassandra persistence — source of truth for
//     offline replay (Phase 3+).
//   - Per-device emit to deviceevent.DeviceRoom(deviceID).
//
// Strict per-device ordering: INCR → Kafka publish → socket emit.
// Cross-device parallelism. Per-device failure isolated by the
// substrate (one device's Kafka blip does not abort the fanout).
//
// DEVICE RESOLUTION:
//
//   - GetOtherUserDeviceIDs(senderID, receiverDeviceID).
//   - Cross-user case (normal): the receiver's deviceID isn't in
//     the sender's device list → exclusion is a no-op, all sender
//     devices are targeted.
//   - Self-message case (sender == receiver): the receiver's
//     deviceID IS in the sender's device list → correctly excluded
//     so the originator doesn't get its own "delivered" confirm.
//
// PER-DEVICE PAYLOAD UNIFORMITY: unlike most substrate-migrated
// events (which carry per-device E2EE ciphertexts), this confirm
// carries the SAME {chatId, messageId, userId, deviceId, status}
// payload for every sender device — the receiver identity (userId
// / deviceId fields) is the same across all targets; only
// deviceEventSeq varies per device (allocated by the substrate).
//
// Fire-and-forget: returns nil for every handled outcome (lookup
// failure, zero target devices, per-device dispatch failure). The
// DELIVERED_ACK handler MUST NOT break on confirm failure — the
// receiver's ack is already processed; the sender-side UI sync is
// a companion-effect best-effort.
//
// Sibling of directmessagedeleteformesync.Service /
// directmessageclearsync.Service / etc. — same migration shape.
package directmessagedeliveredconfirm

import (
	"context"

	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/pkg/logger"
)

// Service implements
// directmessage.DirectMessageDeliveredConfirmDispatcher on top of
// the substrate's EventDispatcher and the project's
// UserDeviceQueryService for sender-device resolution.
type Service struct {
	dispatcher  *eventdispatcher.Service
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires the dispatcher from its two dependencies. Both
// already exist in the DI graph (the substrate + the device query
// service); no new infrastructure is added by this migration.
func NewService(
	dispatcher *eventdispatcher.Service,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{dispatcher: dispatcher, userDevices: userDevices}
}

// Dispatch fans the first-delivery confirmation out to the sender's
// devices via the substrate. Returns nil for every handled outcome
// — never propagates errors that would break the DELIVERED_ACK
// handler's flow.
//
// FLOW:
//
//  1. Resolve the sender's target devices (exclude receiverDeviceID
//     so the self-message edge case doesn't echo the confirm back
//     to the originating device).
//  2. If no target devices, return nil (the sender is fully
//     offline, or only the excluded device is registered).
//  3. Build the per-device payload (SAME payload for every device).
//  4. Hand to EventDispatcher.DispatchToDevices — allocate per-device
//     device_seq → Kafka persist → emit, in that order, per-device
//     parallel.
//
// Failure handling:
//   - Device-lookup failure → log warn + return nil (cache miss +
//     gRPC failure inside GetOtherUserDeviceIDs already resolves to
//     []; only Redis transport failure throws). Best-effort sync.
//   - DispatchToDevices always returns nil (fire-and-forget by
//     substrate contract). Per-device failures already logged by the
//     substrate.
func (s *Service) Dispatch(ctx context.Context, in directmessage.DeliveredConfirmDispatchInput) error {
	if in.SenderID == "" {
		// Defensive — the handler upstream validated the inbound
		// payload's senderId. If we somehow get here with an empty
		// sender, there's nothing to dispatch to.
		return nil
	}

	deviceIDs, err := s.userDevices.GetOtherUserDeviceIDs(ctx, in.SenderID, in.ReceiverDeviceID)
	if err != nil {
		// Redis transport failure during device resolution. Log warn
		// + return nil — the DELIVERED_ACK handler's flow continues;
		// the receiver's ack was processed; the sender-side confirm
		// is a best-effort companion sync.
		logger.Warn("direct-message-delivered-confirm: device resolution failed; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "DELIVERED_CONFIRM",
			"sender_id", in.SenderID,
			"message_count", len(in.MessageIDs),
			"err", err,
		)
		return nil
	}
	if len(deviceIDs) == 0 {
		// No sender devices to confirm to (sender is fully offline,
		// OR only the receiver's own device is in the sender's list
		// in the self-message edge case — already filtered).
		logger.Debug("direct-message-delivered-confirm: no target devices; skipping fanout",
			"category", "DISPATCH",
			"subCategory", "DELIVERED_CONFIRM",
			"sender_id", in.SenderID,
			"message_count", len(in.MessageIDs),
		)
		return nil
	}

	// Build the per-device payload map. Every device gets the SAME
	// payload (the receiver identity is shared across all targets);
	// only deviceEventSeq varies per device (allocated by the
	// substrate). A single shared payload value would also work,
	// but the map shape is what DispatchToDevices accepts — one
	// builder per device, closing over the shared value.
	payload := deviceevent.DirectMessageDeliveredConfirmPayload{
		ChatID:     in.ChatID,
		MessageIDs: in.MessageIDs,
		UserID:     in.ReceiverUserID,
		DeviceID:   in.ReceiverDeviceID,
		Status:     string(in.Status),
	}
	builders := make(map[string]eventdispatcher.PayloadBuilder, len(deviceIDs))
	for _, dID := range deviceIDs {
		// Same payload value for every device. The builder closure
		// returns by value, so all goroutines inside DispatchToDevices
		// see an independent copy — no shared-mutable-state hazard.
		builders[dID] = func() any { return payload }
	}

	// Hand off to the substrate. DispatchToDevices owns the
	// allocate → persist → emit ordering and the per-device
	// parallelism. The wire transformer (toWirePayload in wire.go)
	// adds deviceEventSeq + projects to the public wire shape.
	//
	// UniformDeviceUserIDs — every target device belongs to the
	// SENDER (single-user fanout); the helper builds the
	// deviceID→userID map in one line.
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

// Compile-time assertion: Service satisfies the domain interface.
var _ directmessage.DirectMessageDeliveredConfirmDispatcher = (*Service)(nil)
