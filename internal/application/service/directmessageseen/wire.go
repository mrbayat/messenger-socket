package directmessageseen

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration. Aggregated into the
// project-wide registry by provideWireTransformerRegistry in
// cmd/gateway/providers.go.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageSeen,
			DecodePayload: decodeSeenPayload,
			Transformer:   toDirectMessageSeenWirePayload,
		},
	}
}

func decodeSeenPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageSeenPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageSeen is the value the public wire
// payload's `event` field carries. UNCHANGED from the pre-substrate
// contract — equal to event.DirectMessageSeen (the centralised
// event-name constant). The client routes by this exact string after
// `socket.on("message", ...)`.
//
// NAMING ASYMMETRY with WireEventDirectMessageDeliveredConfirm:
// SEEN is unsuffixed (NOT _CONFIRM) per cross-platform spec — do
// NOT "fix" the asymmetry.
//
// Declared locally (rather than pulling event.DirectMessageSeen)
// to match the sibling wire packages' convention. The two MUST
// stay in lockstep; a divergence here would break clients.
const WireEventDirectMessageSeen = "DIRECT_MESSAGE_SEEN"

// DirectMessageSeenWirePayload is the PUBLIC, client-facing `data`
// shape for the DIRECT_MESSAGE_SEEN event.
//
// PRESERVED from the pre-substrate wire contract — both legacy
// fields kept verbatim:
//   - chatId
//   - messageId
//
// ADDED by the substrate migration:
//   - deviceEventSeq — the per-device monotonic sequence allocated
//     by the substrate via Redis INCR. Each sender device sees its
//     OWN sequence; clients can use it for gap detection / replay
//     requests. Inert for clients that haven't upgraded.
//
// MINIMAL by cross-platform-spec design — do NOT add userId /
// deviceId / status fields here. That asymmetry vs
// DirectMessageDeliveredConfirmWirePayload is intentional and
// load-bearing (the sender's UI already knows the chat and message
// and just needs to flip "delivered" → "seen").
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer (built by response.Success below):
//
//	{
//	  "event":  "DIRECT_MESSAGE_SEEN",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 156,
//	    "chatId":         "chat_1",
//	    "messageId":      "msg_1"
//	  }
//	}
type DirectMessageSeenWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	ChatID         string `json:"chatId"`
	MessageID      string `json:"messageId"`
}

// toDirectMessageSeenWirePayload is the substrate-to-wire
// transformer for DIRECT_MESSAGE_SEEN. Maps the internal envelope
// to the public {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq          → data.deviceEventSeq  (rename)
//   - envelope.Payload.ChatID     → data.chatId          (verbatim)
//   - envelope.Payload.MessageID  → data.messageId       (verbatim)
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType
//   - envelope.CreatedAt
//   - envelope.Metadata
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the per-device emit instead of producing
// garbage.
func toDirectMessageSeenWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageSeenPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageSeen,
		DirectMessageSeenWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			ChatID:         payload.ChatID,
			MessageID:      payload.MessageID,
		},
	)
}
