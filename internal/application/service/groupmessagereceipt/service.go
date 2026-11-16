// Package groupmessagereceipt is the application-layer fan-out for
// group:message:delivered:sync / group:message:read:sync. The
// groupreceiptstatus Kafka handler decodes and validates the envelope
// and calls FanOut; this package resolves the sender's devices,
// persists one row per device in a single DeviceEventStore AppendBatch
// call, and only then emits them with the store-assigned seqs, so an
// offline device receives the tick on replay after reconnecting.
//
//	resolve devices → one AppendBatch → EmitAssignedTargets
//
// Every emitted deviceEventSeq is the seq the store holds for replay
// via LoadBatch.
//
// Persisted rows: one EventTypeGroupMessageDelivered or
// EventTypeGroupMessageRead per device of the sender, all with
// user_id = sender. Every row carries the SAME
// deviceevent.GroupMessageReceiptPayload. NO idempotency_key is
// sent: a redelivered Kafka message appends fresh rows with fresh
// seqs.
//
// Onion: depends on the DeviceEventStoreClient port, EventDispatcher,
// UserDeviceQueryService, and domain types. Kafka topic names never
// reach this package.
package groupmessagereceipt

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/messaging"
)

// Service is the canonical groupmessaging.ReceiptStatusFanOut
// implementation.
type Service struct {
	store       port.DeviceEventStoreClient
	dispatcher  *eventdispatcher.Service
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires receipt-status persist + delivery.
func NewService(
	store port.DeviceEventStoreClient,
	dispatcher *eventdispatcher.Service,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{store: store, dispatcher: dispatcher, userDevices: userDevices}
}

// FanOut persists and emits the matching receipt event to every
// device of data.SenderUserID. Blank and duplicate device IDs are
// skipped; no devices → no RPC and nil.
//
// Returns an error when the device list cannot be resolved or the
// AppendBatch fails (or its response does not match the request
// one-to-one); nothing is emitted then. The emit itself is
// best-effort: the rows are already durable, so a failed emit is
// recovered by replay.
func (s *Service) FanOut(ctx context.Context, data messaging.ReceiptStatusData, timestamp time.Time) error {
	userID := strings.TrimSpace(data.SenderUserID)
	if userID == "" {
		return fmt.Errorf("missing senderUserId")
	}

	eventType, ok := eventTypeForStatus(data.Status)
	if !ok {
		return fmt.Errorf("unknown receipt status %d", data.Status)
	}

	all, err := s.userDevices.GetUserDeviceIDs(ctx, userID)
	if err != nil {
		return fmt.Errorf("resolve user devices: %w", err)
	}

	deviceIDs := make([]string, 0, len(all))
	seen := make(map[string]struct{}, len(all))
	for _, deviceID := range all {
		deviceID = strings.TrimSpace(deviceID)
		if deviceID == "" {
			continue
		}
		if _, dup := seen[deviceID]; dup {
			continue
		}
		seen[deviceID] = struct{}{}
		deviceIDs = append(deviceIDs, deviceID)
	}
	if len(deviceIDs) == 0 {
		return nil
	}

	payload := toPayload(data, timestamp)
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	entries := make([]deviceeventstore.AppendEntry, 0, len(deviceIDs))
	for _, deviceID := range deviceIDs {
		entries = append(entries, deviceeventstore.AppendEntry{
			DeviceID:  deviceID,
			UserID:    userID,
			EventType: string(eventType),
			Payload:   b,
		})
	}

	events, err := deviceeventappend.Correlate(ctx, s.store, entries)
	if err != nil {
		return err
	}
	targets := make([]eventdispatcher.AssignedTarget, 0, len(events))
	for i := range events {
		targets = append(targets, eventdispatcher.AssignedTarget{
			DeviceID: entries[i].DeviceID,
			Seq:      events[i].DeviceSeq,
			Payload:  payload,
		})
	}

	s.dispatcher.EmitAssignedTargets(ctx, userID, eventType, targets, toGroupMessageReceiptWirePayload)
	return nil
}

func eventTypeForStatus(status uint8) (deviceevent.EventType, bool) {
	switch status {
	case messaging.ReceiptStatusDelivered:
		return deviceevent.EventTypeGroupMessageDelivered, true
	case messaging.ReceiptStatusRead:
		return deviceevent.EventTypeGroupMessageRead, true
	default:
		return "", false
	}
}

func toPayload(data messaging.ReceiptStatusData, timestamp time.Time) deviceevent.GroupMessageReceiptPayload {
	var tsMs int64
	if !timestamp.IsZero() {
		tsMs = timestamp.UTC().UnixMilli()
	}
	return deviceevent.GroupMessageReceiptPayload{
		GroupID:                data.GroupID,
		MessageID:              data.MessageID,
		Status:                 data.Status,
		ExpectedRecipientCount: data.ExpectedRecipientCount,
		TimestampMs:            tsMs,
	}
}

var _ groupmessaging.ReceiptStatusFanOut = (*Service)(nil)
