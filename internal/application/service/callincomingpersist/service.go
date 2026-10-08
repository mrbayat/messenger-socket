// Package callincomingpersist persists the call:incoming event of one
// CALL_START for every callee device (envelope receiverDeviceID) in a
// single DeviceEventStore AppendBatch call and then emits them with the
// store-assigned seqs.
//
// The handler calls the two steps around CALL_RINGING:
//
//	Persist (one AppendBatch) → CALL_RINGING to the caller → Emit
//
// so a ringing caller always means every callee device's call:incoming
// is durable, and every emitted deviceEventSeq is the seq the store
// holds for replay via LoadBatch.
//
// Persisted rows: one call:incoming:offline
// (deviceevent.EventTypeCallIncomingOffline) per distinct
// receiverDeviceID, user_id = callee. The stored name differs from the
// wire event (still call:incoming, realtime and replay) so the store
// shows the row exists for offline delivery. Payload is the JSON of
// deviceevent.CallIncomingPayload — the bytes the replay decoder in
// wire.go unmarshals. idempotency_key is
// {callRoomId}:{deviceId}:{eventType}; callRoomId is server-generated
// per CALL_START, so only transport retries of the same AppendBatch
// share keys.
package callincomingpersist

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/deviceeventappend"
	"socket-gateway-service/internal/application/service/eventdispatcher"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Input is everything one CALL_START needs to persist and emit.
type Input struct {
	CallRoomID        string
	CalleeID          string
	CallerID          string
	CallerDeviceID    string
	CallerDisplayName string
	CallType          call.CallType
	Envelopes         []call.CallStartEnvelope
	// Timestamp is the server time of CALL_START (Unix ms).
	Timestamp int64
}

// Persisted holds the callee targets stamped with their store-assigned
// seqs. The zero value emits nothing.
type Persisted struct {
	calleeID string
	targets  []eventdispatcher.AssignedTarget
}

// Service orchestrates the persist + emit pair.
type Service struct {
	store      port.DeviceEventStoreClient
	dispatcher *eventdispatcher.Service
}

// NewService wires the orchestrator.
func NewService(store port.DeviceEventStoreClient, dispatcher *eventdispatcher.Service) *Service {
	return &Service{store: store, dispatcher: dispatcher}
}

// IdempotencyKey builds the AppendBatch idempotency key of one row.
func IdempotencyKey(callRoomID, deviceID string) string {
	return callRoomID + ":" + deviceID + ":" + string(deviceevent.EventTypeCallIncomingOffline)
}

// Persist appends one row per distinct, non-blank receiverDeviceID in
// ONE AppendBatch call (first envelope wins on duplicates) and returns
// them stamped with their seqs. No usable envelope → no RPC and an
// empty Persisted. Any error (RPC, or a response that does not match
// the request one-to-one) means nothing may be emitted.
func (s *Service) Persist(ctx context.Context, in Input) (Persisted, error) {
	p := Persisted{calleeID: in.CalleeID}

	entries := make([]deviceeventstore.AppendEntry, 0, len(in.Envelopes))
	payloads := make([]deviceevent.CallIncomingPayload, 0, len(in.Envelopes))
	seen := make(map[string]struct{}, len(in.Envelopes))
	for _, env := range in.Envelopes {
		deviceID := strings.TrimSpace(env.ReceiverDeviceID)
		if deviceID == "" {
			continue
		}
		if _, dup := seen[deviceID]; dup {
			continue
		}
		seen[deviceID] = struct{}{}

		payload := deviceevent.CallIncomingPayload{
			CallRoomID:        in.CallRoomID,
			CallerID:          in.CallerID,
			CallerDeviceID:    in.CallerDeviceID,
			CallerDisplayName: in.CallerDisplayName,
			CallType:          string(in.CallType),
			Ciphertext:        env.Ciphertext,
			Timestamp:         in.Timestamp,
		}
		b, err := json.Marshal(payload)
		if err != nil {
			return Persisted{}, fmt.Errorf("call-incoming-persist: marshal payload: %w", err)
		}
		entries = append(entries, deviceeventstore.AppendEntry{
			DeviceID:       deviceID,
			UserID:         in.CalleeID,
			EventType:      string(deviceevent.EventTypeCallIncomingOffline),
			Payload:        b,
			IdempotencyKey: IdempotencyKey(in.CallRoomID, deviceID),
		})
		payloads = append(payloads, payload)
	}
	if len(entries) == 0 {
		return p, nil
	}

	events, err := deviceeventappend.Correlate(ctx, s.store, entries)
	if err != nil {
		return Persisted{}, fmt.Errorf("call-incoming-persist: %w", err)
	}

	p.targets = make([]eventdispatcher.AssignedTarget, 0, len(events))
	for i := range events {
		p.targets = append(p.targets, eventdispatcher.AssignedTarget{
			DeviceID: entries[i].DeviceID,
			Seq:      events[i].DeviceSeq,
			Payload:  payloads[i],
		})
	}
	return p, nil
}

// Emit routes the persisted call:incoming events to the callee devices.
// Best-effort: the events are already durable, so a failed emit is
// recovered by replay.
func (s *Service) Emit(ctx context.Context, p Persisted) {
	s.dispatcher.EmitAssignedTargets(ctx, p.calleeID, deviceevent.EventTypeCallIncoming, p.targets, toCallIncomingWirePayload)
}
