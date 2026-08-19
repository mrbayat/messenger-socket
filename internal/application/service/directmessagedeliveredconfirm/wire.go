package directmessagedeliveredconfirm

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration. Aggregated into the
// project-wide registry by provideWireTransformerRegistry in
// cmd/gateway/providers.go; the registry's lookup-by-event_type is
// what lets the replay service rebuild the realtime wire frame
// from the persisted DeviceEventStore payload.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageDeliveredConfirm,
			DecodePayload: decodeDeliveredConfirmPayload,
			Transformer:   toDirectMessageDeliveredConfirmWirePayload,
		},
	}
}

func decodeDeliveredConfirmPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageDeliveredConfirmPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageDeliveredConfirm is the value the public
// wire payload's `event` field carries. UNCHANGED from the
// pre-substrate contract — equal to event.DirectMessageDeliveredConfirm
// (the centralised event-name constant). The client routes by this
// exact string after `socket.on("message", ...)`.
//
// Declared locally (rather than pulling event.DirectMessageDeliveredConfirm)
// to match the sibling wire packages' convention. The two MUST
// stay in lockstep; a divergence here would break clients.
const WireEventDirectMessageDeliveredConfirm = "DIRECT_MESSAGE_DELIVERED_CONFIRM"

// DirectMessageDeliveredConfirmWirePayload is the PUBLIC, client-
// facing `data` shape for the DIRECT_MESSAGE_DELIVERED_CONFIRM
// event.
//
// Wire fields:
//   - chatId
//   - lastDeliveredMsgId  (receiver's delivered cursor)
//   - userId              (the receiver-user whose device acked)
//   - deviceId            (the receiver-device that acked)
//   - status              (AckType — "DELIVERED" today)
//
// ADDED by the substrate migration:
//   - deviceEventSeq — the per-device monotonic sequence allocated
//     by the substrate via Redis INCR. Each sender device sees its
//     OWN sequence (per-device counter); clients can use it for
//     gap detection / replay requests. Inert for clients that
//     haven't upgraded to consume it.
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer (built by response.Success below):
//
//	{
//	  "event":  "DIRECT_MESSAGE_DELIVERED_CONFIRM",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 155,
//	    "chatId":             "chat_1",
//	    "lastDeliveredMsgId": "msg_10",
//	    "userId":             "user_receiver_42",
//	    "deviceId":       "device_recv_001",
//	    "status":         "DELIVERED"
//	  }
//	}
type DirectMessageDeliveredConfirmWirePayload struct {
	DeviceEventSeq     int64  `json:"deviceEventSeq"`
	ChatID             string `json:"chatId"`
	LastDeliveredMsgID string `json:"lastDeliveredMsgId"`
	UserID             string `json:"userId"`
	DeviceID           string `json:"deviceId"`
	Status             string `json:"status"`
}

// toDirectMessageDeliveredConfirmWirePayload is the substrate-to-
// wire transformer for DIRECT_MESSAGE_DELIVERED_CONFIRM. Maps the
// internal envelope to the public {event, status, data} wire shape.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq              → data.deviceEventSeq  (rename)
//   - envelope.Payload.ChatID         → data.chatId          (verbatim)
//   - envelope.Payload.LastDeliveredMsgID → data.lastDeliveredMsgId (verbatim)
//   - envelope.Payload.UserID         → data.userId          (verbatim)
//   - envelope.Payload.DeviceID       → data.deviceId        (verbatim)
//   - envelope.Payload.Status         → data.status          (verbatim)
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side substrate timestamp; not
//                          part of the pre-migration wire contract)
//   - envelope.Metadata    (substrate plumbing)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the per-device emit instead of producing
// garbage.
func toDirectMessageDeliveredConfirmWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageDeliveredConfirmPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventDirectMessageDeliveredConfirm,
		DirectMessageDeliveredConfirmWirePayload{
			DeviceEventSeq:     envelope.DeviceSeq,
			ChatID:             payload.ChatID,
			LastDeliveredMsgID: payload.LastDeliveredMsgID,
			UserID:             payload.UserID,
			DeviceID:           payload.DeviceID,
			Status:             payload.Status,
		},
	)
}
