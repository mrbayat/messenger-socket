package directmessagedeletechatsync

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
			EventType:     deviceevent.EventTypeDirectMessageChatDeleted,
			DecodePayload: decodeChatDeletedPayload,
			Transformer:   toDirectMessageChatDeletedWirePayload,
		},
	}
}

func decodeChatDeletedPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageChatDeletedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageChatDeleted is the value the public wire
// payload's `event` field carries. UNCHANGED from the pre-substrate
// contract — the client routes by this exact string after
// `socket.on("message", ...)`.
//
// Same string as deviceevent.EventTypeDirectMessageChatDeleted (the
// substrate's internal discriminator); they're nonetheless two
// distinct constants in two layers — the substrate's enum is for
// internal classification, this constant is the wire contract.
const WireEventDirectMessageChatDeleted = "DIRECT_MESSAGE_CHAT_DELETED"

// DirectMessageChatDeletedWirePayload is the PUBLIC, client-facing
// `data` shape for the DIRECT_MESSAGE_CHAT_DELETED event.
//
// PRESERVED from the pre-substrate wire contract: ciphertext +
// senderDeviceId — same fields, same camelCase names, same
// semantics.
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
//	  "event":  "DIRECT_MESSAGE_CHAT_DELETED",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "ciphertext":     "U2FsdGVkX1+...",
//	    "senderDeviceId": "device_ios_001"
//	  }
//	}
type DirectMessageChatDeletedWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	Ciphertext     string `json:"ciphertext"`
	SenderDeviceID string `json:"senderDeviceId"`
}

// toDirectMessageChatDeletedWirePayload is the substrate-to-wire
// transformer for DIRECT_MESSAGE_CHAT_DELETED. Maps the internal
// envelope to the public {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.Ciphertext         → data.ciphertext      (verbatim)
//   - envelope.Payload.SenderDeviceID     → data.senderDeviceId  (verbatim)
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side substrate timestamp; not part
//                          of the pre-migration wire contract)
//   - envelope.Metadata    (substrate plumbing)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the emit instead of producing garbage.
func toDirectMessageChatDeletedWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageChatDeletedPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageChatDeleted,
		DirectMessageChatDeletedWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			Ciphertext:     payload.Ciphertext,
			SenderDeviceID: payload.SenderDeviceID,
		},
	)
}
