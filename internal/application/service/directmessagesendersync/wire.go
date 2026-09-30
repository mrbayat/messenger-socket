package directmessagesendersync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	directmessagedelivery "socket-gateway-service/internal/application/service/directmessagedelivery"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireMappings — Phase 3 replay registration for the sender-
// companion fanout. Internal payload is deviceevent.DirectMessageSyncPayload
// (the receiver-side field set plus canSeen).
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeDirectMessageSync,
			DecodePayload: decodeSyncPayload,
			Transformer:   toDirectMessageSyncWirePayload,
		},
	}
}

// decodeSyncPayload pre-sets CanSeen=true: json.Unmarshal leaves absent
// fields untouched, so payloads stored before canSeen existed replay as
// canSeen=true.
func decodeSyncPayload(b []byte) (any, error) {
	p := deviceevent.DirectMessageSyncPayload{CanSeen: true}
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

// DirectMessageSyncWirePayload is the `data` shape of
// DIRECT_MESSAGE_SYNC: the shared receiver-side field set plus
// canSeen, which only the sender's devices receive. canSeen is false
// only when the receiver has blocked the sender.
type DirectMessageSyncWirePayload struct {
	directmessagedelivery.DirectMessageDeliveredWirePayload
	CanSeen bool `json:"canSeen"`
}

// toDirectMessageSyncWirePayload is the substrate-to-wire
// transformer for the SENDER-COMPANION fanout.
//
// Reuses directmessagedelivery.ToDirectMessageDeliveredWirePayload
// for the shared field set, then adds canSeen.
//
// Defensive: returns nil when the envelope's Payload isn't the
// expected type — substrate logs + skips that device's emit.
func toDirectMessageSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.DirectMessageSyncPayload)
	if !ok {
		return nil
	}
	return response.Success(WireEventDirectMessageSync, DirectMessageSyncWirePayload{
		DirectMessageDeliveredWirePayload: directmessagedelivery.ToDirectMessageDeliveredWirePayload(envelope.DeviceSeq, payload.DirectMessageDeliveredPayload),
		CanSeen:                           payload.CanSeen,
	})
}
