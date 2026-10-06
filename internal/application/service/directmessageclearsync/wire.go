package directmessageclearsync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageCleared,
			DecodePayload: decodeClearedPayload,
			Transformer:   toDirectMessageClearSyncWirePayload,
		},
	}
}

func decodeClearedPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageClearedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageClearSync is the value the public wire
// payload's `event` field carries. The client routes by this value
// after `socket.on("message", ...)`.
//
// Distinct from EventTypeDirectMessageCleared (the substrate's
// INTERNAL discriminator, value "DIRECT_MESSAGE_CLEARED"). The two
// are intentionally different: the substrate's enum is for
// internal classification (logs, metrics, persistence in future
// phases); the wire event name is the client's contract. The
// transformer below is the explicit mapping.
const WireEventDirectMessageClearSync = "DIRECT_MESSAGE_CLEAR_SYNC"

// DirectMessageClearSyncWirePayload is the PUBLIC, client-facing
// `data` shape for the DIRECT_MESSAGE_CLEAR_SYNC event. Three
// fields only — anything else (sequence numbers from other
// substrates, internal event_type discriminators, timestamps the
// client doesn't need) is intentionally excluded.
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "DIRECT_MESSAGE_CLEAR_SYNC",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 10,
//	    "senderDeviceId": "device_ios_001",
//	    "ciphertext":     "U2FsdGVkX1+..."
//	  }
//	}
//
// FIELD CHOICES:
//
//   - deviceEventSeq (camelCase): the per-device sequence the
//     DeviceEventStore assigned to this row in AppendBatch (the same
//     seq replay returns). RENAMED from the substrate's internal
//     `device_seq` (snake_case) to the legacy wire field name the
//     client expects.
//
//   - senderDeviceId: which of the user's devices initiated the
//     clear. Lets each receiving companion device distinguish
//     "another of my devices did this" from rare misdelivery.
//
//   - ciphertext: per-device E2EE payload (different per device —
//     encrypted for THAT device's key material).
type DirectMessageClearSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// toDirectMessageClearSyncWirePayload is the substrate-to-wire
// transformer for DIRECT_MESSAGE_CLEAR_SYNC. Maps the internal
// envelope to the public {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.SenderDeviceID     → data.senderDeviceId
//   - envelope.Payload.Ciphertext         → data.ciphertext
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side timestamp; the payload's
//                          ClearedAt is the client-relevant one)
//   - envelope.Metadata    (substrate plumbing)
//   - envelope.Payload.ClearedAt (intentionally omitted from the
//                                 wire — the legacy contract has
//                                 three fields only; clients that
//                                 need a timestamp can extract it
//                                 from the decrypted ciphertext)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the emit instead of producing garbage.
func toDirectMessageClearSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageClearedPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageClearSync,
		DirectMessageClearSyncWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			SenderDeviceID: payload.SenderDeviceID,
			Ciphertext:     payload.Ciphertext,
		},
	)
}
