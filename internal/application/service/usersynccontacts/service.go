// Package usersynccontacts is the application-layer fan-out for
// user:sync:contacts. The usercontactsupdated Kafka handler decodes
// and validates the envelope and calls FanOut; this package resolves
// the user's other devices, persists one row per device in a single
// DeviceEventStore AppendBatch call, and only then emits them with the
// store-assigned seqs, so an offline device receives the contacts on
// replay after reconnecting.
//
//	resolve devices → one AppendBatch → EmitAssignedTargets
//
// Every emitted deviceEventSeq is the seq the store holds for replay
// via LoadBatch.
//
// Persisted rows: one user:sync:contacts
// (deviceevent.EventTypeUserSyncContacts) per other device of the
// user, all with user_id = that user. Every row carries the SAME
// payload — the JSON of the internal deviceevent.UserSyncContactsPayload,
// i.e. the bytes the replay decoder in wire.go unmarshals. NO
// idempotency_key is sent: a redelivered Kafka message appends fresh
// rows with fresh seqs.
//
// Onion: depends on the DeviceEventStoreClient port, EventDispatcher,
// UserDeviceQueryService, and domain types. Kafka topic names never
// reach this package.
package usersynccontacts

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/application/service/userdevicequery"
	"socket-gateway-service/internal/domain/contact"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/messaging"
)

// Service is the canonical contact.SyncFanOut implementation.
type Service struct {
	store       port.DeviceEventStoreClient
	dispatcher  *eventdispatcher.Service
	userDevices userdevicequery.UserDeviceQueryService
}

// NewService wires contacts-sync persist + delivery.
func NewService(
	store port.DeviceEventStoreClient,
	dispatcher *eventdispatcher.Service,
	userDevices userdevicequery.UserDeviceQueryService,
) *Service {
	return &Service{store: store, dispatcher: dispatcher, userDevices: userDevices}
}

// FanOut persists and emits user:sync:contacts (newContacts,
// removeContacts, changeType) to every device of data.UserID except
// data.DeviceID. Blank and duplicate device IDs are skipped; no other
// device → no RPC and nil.
//
// Returns an error when the device list cannot be resolved or the
// AppendBatch fails (or its response does not match the request
// one-to-one); nothing is emitted then. The error reaches the Kafka
// runner, whose commit policy currently marks the offset regardless,
// so the event is lost until that policy gains a retry. The emit
// itself is best-effort: the rows are already durable, so a failed
// emit is recovered by replay.
func (s *Service) FanOut(ctx context.Context, data messaging.UserContactsUpdatedData) error {
	userID := data.UserID
	others, err := s.userDevices.GetOtherUserDeviceIDs(ctx, userID, data.DeviceID)
	if err != nil {
		return fmt.Errorf("resolve user devices: %w", err)
	}

	deviceIDs := make([]string, 0, len(others))
	seen := make(map[string]struct{}, len(others))
	for _, deviceID := range others {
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

	payload := toPayload(data)
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	entries := make([]deviceeventstore.AppendEntry, 0, len(deviceIDs))
	for _, deviceID := range deviceIDs {
		entries = append(entries, deviceeventstore.AppendEntry{
			DeviceID:  deviceID,
			UserID:    userID,
			EventType: string(deviceevent.EventTypeUserSyncContacts),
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

	s.dispatcher.EmitAssignedTargets(ctx, userID, deviceevent.EventTypeUserSyncContacts, targets, toUserSyncContactsWirePayload)
	return nil
}

func toPayload(data messaging.UserContactsUpdatedData) deviceevent.UserSyncContactsPayload {
	out := make([]deviceevent.UserSyncContact, 0, len(data.NewContacts))
	for _, c := range data.NewContacts {
		out = append(out, deviceevent.UserSyncContact{
			ContactUserID:      c.ContactUserID,
			DirectChatID:       c.DirectChatID,
			ContactPhone:       c.ContactPhone,
			ContactDisplayName: c.ContactDisplayName,
		})
	}
	return deviceevent.UserSyncContactsPayload{
		Contacts:       out,
		RemoveContacts: data.RemoveContacts,
		ChangeType:     data.ChangeType,
	}
}

var _ contact.SyncFanOut = (*Service)(nil)
