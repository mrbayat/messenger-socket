package editdirectmessagesendersync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration for the sender-
// companion edit fanout. Same internal payload struct as the
// receiver-side delivery; distinct EventType
// (EventTypeDirectMessageEditSync) so the registry stays
// one-to-one and replay picks the companion transformer.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageEditSync,
			DecodePayload: decodeEditSyncPayload,
			Transformer:   toEditDirectMessageCompanionWirePayload,
		},
	}
}

func decodeEditSyncPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageEditedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventEditDirectMessageSync is the value the public wire
// payload's `event` field carries for the SENDER-COMPANION fanout.
// Distinct from WireEventEditDirectMessage (receiver-side) so
// clients route directly rather than comparing senderUserId ==
// currentUserId.
const WireEventEditDirectMessageSync = "EDIT_DIRECT_MESSAGE_SYNC"

// EditDirectMessageCompanionWirePayload is the PUBLIC, client-facing
// `data` shape for the SENDER-COMPANION fanout.
//
// CRITICAL DIFFERENCE vs the receiver wire payload (see
// editdirectmessagedelivery/wire.go): SenderUserID is INTENTIONALLY
// OMITTED. The companion devices are the sender's own devices —
// they already know who they are; carrying senderUserId on the wire
// would be redundant noise and (mildly) leak information about
// envelope identity to anyone observing the traffic. The two
// fanouts produce two different wire shapes by design.
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "EDIT_DIRECT_MESSAGE_SYNC",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq":  42,
//	    "messageId":       "msg_abc",
//	    "chatId":          "chat_xyz",
//	    "receiverUserId":  "user_recv",
//	    "senderDeviceId":  "device_ios_001",
//	    "ciphertext":      "U2FsdGVkX1+..."
//	  }
//	}
//
// ReceiverUserID stays on the wire so the companion device's UI can
// correctly attribute the edit to the right conversation (the
// chatId alone identifies the conversation, but the receiverUserId
// is the conversational counterparty — useful for grouping/display).
type EditDirectMessageCompanionWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	MessageID      string `json:"messageId"`
	ChatID         string `json:"chatId"`
	ReceiverUserID string `json:"receiverUserId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
	// NO SenderUserID — intentional. Companion devices belong to the
	// sender and already know the sender's userId.
}

// toEditDirectMessageCompanionWirePayload is the substrate-to-wire
// transformer for the SENDER-COMPANION fanout.
//
// Defensive: returns nil when the envelope's Payload isn't the
// expected type — substrate logs + skips that device's emit.
func toEditDirectMessageCompanionWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageEditedPayload)
	if !ok {
		return nil
	}
	data := EditDirectMessageCompanionWirePayload{
		DeviceEventSeq: envelope.DeviceSeq,
		MessageID:      payload.MessageID,
		ChatID:         payload.ChatID,
		ReceiverUserID: payload.ReceiverUserID,
		SenderDeviceID: payload.SenderDeviceID,
		Ciphertext:     payload.Ciphertext,
	}
	return response.Success(WireEventEditDirectMessageSync, data)
}
