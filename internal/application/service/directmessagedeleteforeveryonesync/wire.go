package directmessagedeleteforeveryonesync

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
			EventType:     deviceevent.EventTypeDirectMessageDeletedForEveryone,
			DecodePayload: decodeDeletedForEveryonePayload,
			Transformer:   toDirectMessageDeletedForEveryoneWirePayload,
		},
	}
}

func decodeDeletedForEveryonePayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageDeletedForEveryonePayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageDeletedForEveryone is the value the public
// wire payload's `event` field carries. UNCHANGED from the
// pre-substrate contract — the client routes by this exact string
// after `socket.on("message", ...)`.
//
// Same string as deviceevent.EventTypeDirectMessageDeletedForEveryone
// (the substrate's internal discriminator); the two are nonetheless
// distinct constants in distinct layers — the substrate enum is for
// internal classification, this constant is the wire contract.
const WireEventDirectMessageDeletedForEveryone = "DIRECT_MESSAGE_DELETED_FOR_EVERYONE"

// DirectMessageDeletedForEveryoneWirePayload is the PUBLIC,
// client-facing `data` shape for the
// DIRECT_MESSAGE_DELETED_FOR_EVERYONE event.
//
// PRESERVED from the pre-substrate wire contract: chatId +
// ciphertext + senderId + senderDeviceId — same fields, same
// camelCase names, same semantics. IDENTICAL shape received by
// both receiver devices AND sender-companion devices (the routing
// is server-side; the wire payload doesn't differ between the
// two).
//
// ADDED by the substrate migration: deviceEventSeq — the per-device
// monotonic sequence the substrate allocates via Redis INCR.
// Clients can use it (in future phases) for gap detection / replay
// requests; today it's additive and inert for clients that haven't
// upgraded.
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "DIRECT_MESSAGE_DELETED_FOR_EVERYONE",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "chatId":         "chat_abc",
//	    "ciphertext":     "U2FsdGVkX1+...",
//	    "senderId":       "user_xyz",
//	    "senderDeviceId": "device_ios_001"
//	  }
//	}
type DirectMessageDeletedForEveryoneWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	ChatID         string `json:"chatId"`
	Ciphertext     string `json:"ciphertext"`
	SenderID       string `json:"senderId"`
	SenderDeviceID string `json:"senderDeviceId"`
}

// toDirectMessageDeletedForEveryoneWirePayload is the substrate-to-
// wire transformer for DIRECT_MESSAGE_DELETED_FOR_EVERYONE. Maps
// the internal envelope to the public {event, status, data} wire
// shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.ChatID             → data.chatId          (verbatim)
//   - envelope.Payload.Ciphertext         → data.ciphertext      (verbatim)
//   - envelope.Payload.SenderID           → data.senderId        (verbatim)
//   - envelope.Payload.SenderDeviceID     → data.senderDeviceId  (verbatim)
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side substrate timestamp; not
//                          part of the pre-migration wire contract)
//   - envelope.Metadata    (substrate plumbing)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the emit instead of producing garbage.
func toDirectMessageDeletedForEveryoneWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageDeletedForEveryonePayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageDeletedForEveryone,
		DirectMessageDeletedForEveryoneWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			ChatID:         payload.ChatID,
			Ciphertext:     payload.Ciphertext,
			SenderID:       payload.SenderID,
			SenderDeviceID: payload.SenderDeviceID,
		},
	)
}
