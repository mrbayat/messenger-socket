package editdirectmessagedelivery

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration for the receiver-side
// edit fanout. One mapping for EventTypeDirectMessageEdited.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageEdited,
			DecodePayload: decodeEditedPayload,
			Transformer:   toEditDirectMessageReceiverWirePayload,
		},
	}
}

func decodeEditedPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageEditedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventEditDirectMessage is the value the public wire payload's
// `event` field carries for the RECEIVER-side fanout of
// EDIT_DIRECT_MESSAGE. SAME string as the inbound event name —
// directionality is the discriminator (client → server for inbound;
// server → receiver devices for the fanout).
//
// The substrate-internal discriminator
// (deviceevent.EventTypeDirectMessageEdited, "DIRECT_MESSAGE_EDITED")
// is a DIFFERENT string — the substrate enum names the operation
// from the system's perspective; this wire constant names it from
// the client's perspective. The two are intentionally distinct.
const WireEventEditDirectMessage = "EDIT_DIRECT_MESSAGE"

// EditDirectMessageReceiverWirePayload is the PUBLIC, client-facing
// `data` shape for the receiver-side fanout. Carries everything the
// receiver's UI needs to render the edit: the message id (so the
// client can find the message to replace), the new ciphertext, the
// chat id, and BOTH sender ids (so the client can verify the sender
// is allowed to edit and which device originated the edit).
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "EDIT_DIRECT_MESSAGE",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq":  42,
//	    "messageId":       "msg_abc",
//	    "chatId":          "chat_xyz",
//	    "receiverUserId":  "user_recv",
//	    "senderUserId":    "user_send",
//	    "senderDeviceId":  "device_ios_001",
//	    "ciphertext":      "U2FsdGVkX1+..."
//	  }
//	}
//
// SenderUserID is intentionally PRESENT on the receiver wire payload
// (it is ABSENT on the companion wire payload — companion devices
// already know who they are).
type EditDirectMessageReceiverWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	MessageID      string `json:"messageId"`
	ChatID         string `json:"chatId"`
	ReceiverUserID string `json:"receiverUserId"`
	SenderUserID   string `json:"senderUserId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// toEditDirectMessageReceiverWirePayload is the substrate-to-wire
// transformer for the RECEIVER-side fanout. Wraps the converted
// payload in {event:"EDIT_DIRECT_MESSAGE", status:"success",
// data:{...}}.
//
// Defensive: returns nil when the envelope's Payload isn't the
// expected type — substrate logs + skips that device's emit.
func toEditDirectMessageReceiverWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageEditedPayload)
	if !ok {
		return nil
	}
	data := EditDirectMessageReceiverWirePayload{
		DeviceEventSeq: envelope.DeviceSeq,
		MessageID:      payload.MessageID,
		ChatID:         payload.ChatID,
		ReceiverUserID: payload.ReceiverUserID,
		SenderUserID:   payload.SenderUserID,
		SenderDeviceID: payload.SenderDeviceID,
		Ciphertext:     payload.Ciphertext,
	}
	return response.Success(WireEventEditDirectMessage, data)
}
