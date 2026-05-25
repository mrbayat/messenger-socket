package directmessagesendersync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	directmessagedelivery "socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration for the sender-
// companion fanout. Same internal payload struct as the
// receiver-side delivery (the two share
// deviceevent.DirectMessageDeliveredPayload); only the wire event
// name + transformer differ.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageSync,
			DecodePayload: decodeSyncPayload,
			Transformer:   toDirectMessageSyncWirePayload,
		},
	}
}

func decodeSyncPayload(b []byte) (any, error) {
	var p deviceevent.DirectMessageDeliveredPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}

// WireEventDirectMessageSync is the value the public wire payload's
// `event` field carries for the SENDER-COMPANION fanout. UNCHANGED
// from the pre-substrate contract — the client routes by this
// exact string after `socket.on("message", ...)`. Distinct from
// WireEventDirectMessageDelivered (receiver-side) so clients route
// directly rather than comparing senderUserId == currentUserId.
//
// Same string as deviceevent.EventTypeDirectMessageSync (the
// substrate-internal discriminator); the two are nonetheless
// distinct constants in distinct layers — the substrate enum is
// for internal classification, this constant is the wire contract.
const WireEventDirectMessageSync = "DIRECT_MESSAGE_SYNC"

// toDirectMessageSyncWirePayload is the substrate-to-wire
// transformer for the SENDER-COMPANION fanout.
//
// Same wire data shape as the receiver-side fanout
// (directmessagedelivery.DirectMessageDeliveredWirePayload) —
// imported here so the two transformers share one source of truth
// for the field set. Only the outer `event` name differs.
//
// Defensive: returns nil when the envelope's Payload isn't the
// expected type — substrate logs + skips that device's emit.
func toDirectMessageSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	data, ok := directmessagedelivery.BuildDirectMessageDeliveredWirePayload(envelope)
	if !ok {
		return nil
	}
	return response.Success(WireEventDirectMessageSync, data)
}
