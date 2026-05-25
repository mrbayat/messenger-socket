package directmessagedeleteformesync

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
			EventType:     deviceevent.EventTypeDirectMessageDeletedForMe,
			DecodePayload: decodeDeletedForMePayload,
			Transformer:   toDirectMessageDeletedForMeWirePayload,
		},
	}
}

func decodeDeletedForMePayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageDeletedForMePayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageDeletedForMe is the value the public wire
// payload's `event` field carries. UNCHANGED from the pre-substrate
// contract — the client routes by this exact string after
// `socket.on("message", ...)`.
//
// Same string as deviceevent.EventTypeDirectMessageDeletedForMe
// (the substrate's internal discriminator); they're nonetheless
// two distinct constants in two layers — the substrate's enum is
// for internal classification, this constant is the wire contract.
const WireEventDirectMessageDeletedForMe = "DIRECT_MESSAGE_DELETED_FOR_ME"

// DirectMessageDeletedForMeWirePayload is the PUBLIC, client-facing
// `data` shape for the DIRECT_MESSAGE_DELETED_FOR_ME event.
//
// PRESERVED from the pre-substrate wire contract: chatId +
// ciphertext + senderDeviceId — same fields, same camelCase names,
// same semantics.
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
//	  "event":  "DIRECT_MESSAGE_DELETED_FOR_ME",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "chatId":         "chat_abc",
//	    "ciphertext":     "U2FsdGVkX1+...",
//	    "senderDeviceId": "device_ios_001"
//	  }
//	}
type DirectMessageDeletedForMeWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	ChatID         string `json:"chatId"`
	Ciphertext     string `json:"ciphertext"`
	SenderDeviceID string `json:"senderDeviceId"`
}

// toDirectMessageDeletedForMeWirePayload is the substrate-to-wire
// transformer for DIRECT_MESSAGE_DELETED_FOR_ME. Maps the internal
// envelope to the public {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.ChatID             → data.chatId          (verbatim)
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
func toDirectMessageDeletedForMeWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageDeletedForMePayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageDeletedForMe,
		DirectMessageDeletedForMeWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			ChatID:         payload.ChatID,
			Ciphertext:     payload.Ciphertext,
			SenderDeviceID: payload.SenderDeviceID,
		},
	)
}
