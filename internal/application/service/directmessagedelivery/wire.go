package directmessagedelivery

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings exposes this package's Phase 3 replay registration
// — one Mapping per event_type the package owns at the dispatcher
// layer. Imported by the gateway's wire-transformer-registry
// bootstrap provider so replay can reconstruct realtime wire
// shapes from DeviceEventStore-stored payloads.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageDelivered,
			DecodePayload: decodeDeliveredPayload,
			Transformer:   toDirectMessageDeliveredWirePayload,
		},
	}
}

func decodeDeliveredPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageDeliveredPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageDelivered is the value the public wire
// payload's `event` field carries for the RECEIVER-side fanout of
// DIRECT_MESSAGE_SEND. UNCHANGED from the pre-substrate contract —
// the client routes by this exact string after
// `socket.on("message", ...)`.
//
// Same string as deviceevent.EventTypeDirectMessageDelivered (the
// substrate-internal discriminator); the two are nonetheless
// distinct constants in distinct layers — the substrate enum is for
// internal classification, this constant is the wire contract.
const WireEventDirectMessageDelivered = "DIRECT_MESSAGE_DELIVERED"

// DirectMessageDeliveredWirePayload is the PUBLIC, client-facing
// `data` shape for the DIRECT_MESSAGE_DELIVERED and
// DIRECT_MESSAGE_SYNC events. The two events share an IDENTICAL
// wire data shape — the legacy convention reused the
// DirectMessageDeliveredEvent struct for both the receiver fanout
// and the sender-companion fanout, distinguishing the two only by
// the outer `event` name. That convention is preserved here.
//
// This struct lives in the delivery package (the "primary" of the
// two paths); the sender-companion transformer in
// directmessagesendersync/wire.go imports it. A single struct
// keeps the shared wire contract in one place.
//
// PRESERVED from the pre-substrate wire contract: 10 fields
// (messageId, messageType, replyToMessageId, isForward, chatId,
// timestamp, receiverUserId, senderUserId, senderDeviceId,
// ciphertext) — same camelCase names, same semantics.
//
// ADDED by the substrate migration: deviceEventSeq — the per-device
// monotonic sequence the DeviceEventStore assigns on AppendBatch.
// Clients can use it (in future phases) for gap detection / replay
// requests; today it's additive and inert for clients that haven't
// upgraded.
//
// ADDED (sender displayName): displayName — the sender's display
// name sourced from the authenticated session. Additive + omitempty;
// present on the receiver-side DIRECT_MESSAGE_DELIVERED fanout and
// omitted on the sender-companion DIRECT_MESSAGE_SYNC fanout (which
// does not populate it).
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "DIRECT_MESSAGE_DELIVERED",   // or "DIRECT_MESSAGE_SYNC"
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq":  42,
//	    "messageId":       "msg_abc",
//	    "messageType":     "text",
//	    "replyToMessageId":"...",            // omitempty
//	    "isForward":       false,            // omitempty
//	    "chatId":          "chat_xyz",
//	    "timestamp":       1716553200000,
//	    "receiverUserId":  "user_recv",
//	    "senderUserId":    "user_send",
//	    "senderDeviceId":  "device_ios_001",
//	    "displayName":     "Ada Lovelace",     // omitempty
//	    "ciphertext":      "U2FsdGVkX1+..."
//	  }
//	}
type DirectMessageDeliveredWirePayload struct {
	DeviceEventSeq   int64            `json:"deviceEventSeq"`
	MessageID        string           `json:"messageId"`
	MessageType      chat.MessageType `json:"messageType"`
	ReplyToMessageID string           `json:"replyToMessageId,omitempty"`
	IsForward        bool             `json:"isForward,omitempty"`
	ChatID           string           `json:"chatId"`
	Timestamp        int64            `json:"timestamp"`
	ReceiverUserID   string           `json:"receiverUserId"`
	SenderUserID     string           `json:"senderUserId"`
	SenderDeviceID   string           `json:"senderDeviceId"`
	DisplayName      string           `json:"displayName,omitempty"`
	Ciphertext       string           `json:"ciphertext"`
}

// BuildDirectMessageDeliveredWirePayload maps an envelope (internal
// substrate) + the embedded DirectMessageDeliveredPayload (also
// internal) into the wire shape — without the {event, status, data}
// outer wrapping. Exported so the sender-companion transformer can
// share this conversion before wrapping with its own event name.
//
// Returns (payload, true) on success; (zero-value, false) when the
// envelope's Payload isn't the expected type (programmer-error
// defensive check — substrate logs + skips emit).
func BuildDirectMessageDeliveredWirePayload(envelope deviceevent.DeviceEvent) (DirectMessageDeliveredWirePayload, bool) {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageDeliveredPayload)
	if !ok {
		return DirectMessageDeliveredWirePayload{}, false
	}
	return ToDirectMessageDeliveredWirePayload(envelope.DeviceSeq, payload), true
}

// ToDirectMessageDeliveredWirePayload maps the shared internal payload
// plus its device seq into the wire shape. Exported so the
// sender-companion transformer, whose envelope carries a
// DirectMessageSyncPayload, can reuse the shared field mapping.
func ToDirectMessageDeliveredWirePayload(deviceSeq int64, payload deviceevent.DirectMessageDeliveredPayload) DirectMessageDeliveredWirePayload {
	return DirectMessageDeliveredWirePayload{
		DeviceEventSeq:   deviceSeq,
		MessageID:        payload.MessageID,
		MessageType:      chat.MessageType(payload.MessageType),
		ReplyToMessageID: payload.ReplyToMessageID,
		IsForward:        payload.IsForward,
		ChatID:           payload.ChatID,
		Timestamp:        payload.Timestamp,
		ReceiverUserID:   payload.ReceiverUserID,
		SenderUserID:     payload.SenderUserID,
		SenderDeviceID:   payload.SenderDeviceID,
		DisplayName:      payload.DisplayName,
		Ciphertext:       payload.Ciphertext,
	}
}

// toDirectMessageDeliveredWirePayload is the substrate-to-wire
// transformer for the RECEIVER-side fanout. Wraps the converted
// payload in {event:"DIRECT_MESSAGE_DELIVERED", status:"success",
// data:{...}}.
//
// Defensive: returns nil when the envelope's Payload isn't the
// expected type — substrate logs + skips that device's emit.
func toDirectMessageDeliveredWirePayload(envelope deviceevent.DeviceEvent) any {
	data, ok := BuildDirectMessageDeliveredWirePayload(envelope)
	if !ok {
		return nil
	}
	return response.Success(WireEventDirectMessageDelivered, data)
}
