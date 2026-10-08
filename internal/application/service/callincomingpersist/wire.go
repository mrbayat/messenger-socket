package callincomingpersist

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
)

// WireEventCallIncoming is the public `event` field of the realtime
// emit. Same string as deviceevent.EventTypeCallIncoming.
const WireEventCallIncoming = event.CallIncoming

// WireEventCallIncomingOffline is the public `event` field of a
// replayed row inside DEVICE_EVENT_BATCH.
const WireEventCallIncomingOffline = event.CallIncomingOffline

// CallIncomingWirePayload is the public `data` shape for call:incoming:
// server-assigned room id, caller identity from the authenticated
// session, call medium, the device's own ciphertext, and
// deviceEventSeq so the client can gap-detect and replay matches
// realtime. Timestamp is the server time of CALL_START (Unix ms), so a
// replayed call can be judged by age. No chatType.
type CallIncomingWirePayload struct {
	DeviceEventSeq    int64         `json:"deviceEventSeq"`
	CallRoomID        string        `json:"callRoomId"`
	CallerID          string        `json:"callerId"`
	CallerDeviceID    string        `json:"callerDeviceId"`
	CallerDisplayName string        `json:"callerDisplayName"`
	CallType          call.CallType `json:"callType"`
	Ciphertext        string        `json:"ciphertext"`
	Timestamp         int64         `json:"timestamp"`
}

func toCallIncomingWirePayload(envelope deviceevent.DeviceEvent) any {
	return toWirePayload(WireEventCallIncoming, envelope)
}

func toCallIncomingOfflineWirePayload(envelope deviceevent.DeviceEvent) any {
	return toWirePayload(WireEventCallIncomingOffline, envelope)
}

func toWirePayload(wireEvent string, envelope deviceevent.DeviceEvent) any {
	p, ok := envelope.Payload.(deviceevent.CallIncomingPayload)
	if !ok {
		return nil
	}
	// Rows persisted before payload Timestamp existed fall back to the
	// row's created_at, written in the same CALL_START.
	timestamp := p.Timestamp
	if timestamp == 0 {
		timestamp = envelope.CreatedAt
	}
	return response.Success(wireEvent, CallIncomingWirePayload{
		DeviceEventSeq:    envelope.DeviceSeq,
		CallRoomID:        p.CallRoomID,
		CallerID:          p.CallerID,
		CallerDeviceID:    p.CallerDeviceID,
		CallerDisplayName: p.CallerDisplayName,
		CallType:          call.CallType(p.CallType),
		Ciphertext:        p.Ciphertext,
		Timestamp:         timestamp,
	})
}

// WireMappings registers the replay decoder + transformer for the stored
// event_type call:incoming:offline, and for call:incoming rows persisted
// before that name existed (a registry miss fails the device's replay).
// Both replay as the call:incoming:offline wire event; the realtime
// emit stays call:incoming.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeCallIncomingOffline,
			DecodePayload: decodeCallIncomingPayload,
			Transformer:   toCallIncomingOfflineWirePayload,
		},
		{
			EventType:     deviceevent.EventTypeCallIncoming,
			DecodePayload: decodeCallIncomingPayload,
			Transformer:   toCallIncomingOfflineWirePayload,
		},
	}
}

func decodeCallIncomingPayload(b []byte) (any, error) {
	var p deviceevent.CallIncomingPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
