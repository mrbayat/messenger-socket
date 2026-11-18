// Package sessionlogout is the application-layer fan-out for
// SESSION_LOGOUT. The usersessionslogoutrequested (legacy) and
// userauthevents (outbox) Kafka handlers
// decodes and validates the envelope and calls FanOut; this package
// persists one row per listed device in a single DeviceEventStore
// AppendBatch call, emits them with the store-assigned seqs, and then
// sends user:update:devices to presence subscribers of that user.
//
//	filter devices → one AppendBatch → EmitAssignedTargets → DevicesChangedFanOut
//
// Every emitted deviceEventSeq is the seq the store holds for replay
// via LoadBatch. user:update:devices is NOT a substrate
// event (no device_seq, not persisted, not replayed); only its order
// relative to the persist is owned here.
//
// Persisted rows: one SESSION_LOGOUT (deviceevent.EventTypeSessionLogout)
// per listed device, all with user_id = that user and the same
// payload — the JSON of the empty deviceevent.SessionLogoutPayload
// ({}), i.e. the bytes the replay decoder in wire.go unmarshals. NO
// idempotency_key is sent: a redelivered Kafka message appends fresh
// rows with fresh seqs.
//
// Onion: depends on the DeviceEventStoreClient port, EventDispatcher,
// DevicesChangedFanOut, and domain types. Kafka topic names never
// reach this package.
package sessionlogout

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/domain/session"
	"socket-gateway-service/internal/domain/userdevice"
)

// Service is the canonical session.LogoutFanOut implementation.
type Service struct {
	store      port.DeviceEventStoreClient
	dispatcher *eventdispatcher.Service
	devices    userdevice.DevicesChangedFanOut
}

// NewService wires logout persist + delivery and the devices-changed
// nudge (subscribers of the logged-out user's presence).
func NewService(
	store port.DeviceEventStoreClient,
	dispatcher *eventdispatcher.Service,
	devices userdevice.DevicesChangedFanOut,
) *Service {
	return &Service{store: store, dispatcher: dispatcher, devices: devices}
}

// FanOut persists and emits SESSION_LOGOUT to each listed device of
// userID, then sends user:update:devices {userId} to that user's live
// sessions and presence subscribers (same DevicesChangedFanOut path as
// user.devices.changed). Blank and duplicate device IDs are skipped;
// no usable device → no RPC, but the nudge is still sent.
//
// Returns an error when the AppendBatch fails (or its response does
// not match the request one-to-one); nothing is emitted and the nudge
// is NOT sent then, so a retry of the message performs both together.
// The emit itself is best-effort: the rows are already durable, so a
// failed emit is recovered by replay.
func (s *Service) FanOut(ctx context.Context, userID string, devices []string) error {
	deviceIDs := make([]string, 0, len(devices))
	seen := make(map[string]struct{}, len(devices))
	for _, deviceID := range devices {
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

	if len(deviceIDs) > 0 {
		if err := s.persistAndEmit(ctx, userID, deviceIDs); err != nil {
			return err
		}
	}

	s.devices.FanOut(ctx, userID)
	return nil
}

func (s *Service) persistAndEmit(ctx context.Context, userID string, deviceIDs []string) error {
	payload := deviceevent.SessionLogoutPayload{}
	b, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("marshal payload: %w", err)
	}
	entries := make([]deviceeventstore.AppendEntry, 0, len(deviceIDs))
	for _, deviceID := range deviceIDs {
		entries = append(entries, deviceeventstore.AppendEntry{
			DeviceID:  deviceID,
			UserID:    userID,
			EventType: string(deviceevent.EventTypeSessionLogout),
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

	s.dispatcher.EmitAssignedTargets(ctx, userID, deviceevent.EventTypeSessionLogout, targets, toSessionLogoutWirePayload)
	return nil
}

var _ session.LogoutFanOut = (*Service)(nil)
