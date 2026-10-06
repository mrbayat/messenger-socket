package pinchatsync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireEventPinChatSync is the value the public wire payload's
// `event` field carries. Same string value as
// deviceevent.EventTypeChatPinned (the substrate's internal
// discriminator); the two are formally independent — the
// substrate enum is for internal classification (logs, metrics,
// persistence keys), this constant is the client contract.
const WireEventPinChatSync = "PIN_CHAT_SYNC"

// PinChatSyncWirePayload is the PUBLIC, client-facing `data` shape
// for PIN_CHAT_SYNC. Three fields only — anything else (internal
// substrate timestamps, event_type discriminators, payload
// wrappers) is intentionally excluded.
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "PIN_CHAT_SYNC",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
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
//     `device_seq` (snake_case) at the transformer boundary.
//
//   - senderDeviceId: which of the user's devices initiated the
//     pin. Lets each receiving companion device distinguish
//     "another of my devices did this" from rare misdelivery.
//     Sourced from the authenticated session — never from the
//     inbound payload.
//
//   - ciphertext: per-device E2EE payload (different per device —
//     encrypted for THAT device's key material). The chat being
//     pinned is encoded inside; the gateway never decrypts.
type PinChatSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// toPinChatSyncWirePayload is the substrate-to-wire transformer
// for PIN_CHAT_SYNC. Maps the internal envelope to the public
// {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.SenderDeviceID     → data.senderDeviceId
//   - envelope.Payload.Ciphertext         → data.ciphertext
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side timestamp)
//   - envelope.Metadata    (substrate plumbing)
//   - envelope.Payload.PinnedAt (intentionally omitted — the
//                                legacy contract has three fields
//                                only; clients that need a
//                                timestamp can extract it from
//                                the decrypted ciphertext)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the emit instead of producing garbage.
func toPinChatSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.ChatPinnedPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventPinChatSync,
		PinChatSyncWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			SenderDeviceID: payload.SenderDeviceID,
			Ciphertext:     payload.Ciphertext,
		},
	)
}

// WireMappings — Phase 3 replay registration. Aggregated by the
// gateway's wire-transformer-registry bootstrap provider so replay
// reconstructs realtime wire shapes from DeviceEventStore-stored payloads
// using the SAME transformer realtime uses (identity, not
// equivalent).
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeChatPinned,
			DecodePayload: decodeChatPinnedPayload,
			Transformer:   toPinChatSyncWirePayload,
		},
	}
}

// decodeChatPinnedPayload deserializes the DeviceEventStore-stored BLOB
// (JSON of the internal ChatPinnedPayload struct) back into the
// same typed value realtime dispatch put in the envelope, so the
// transformer's type-assertion above succeeds at replay time.
func decodeChatPinnedPayload(b []byte) (any, error) {
	var p deviceevent.ChatPinnedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
