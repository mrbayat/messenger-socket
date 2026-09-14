package sessionlogout

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
)

// WireEventSessionLogout is the public `event` field. Same string
// as deviceevent.EventTypeSessionLogout and event.SessionLogout;
// the transformer fully controls the wire name.
const WireEventSessionLogout = event.SessionLogout

// SessionLogoutWirePayload is the public `data` shape for
// SESSION_LOGOUT. The Kafka trigger carries no application fields;
// deviceEventSeq is added at the transformer boundary so the client
// can gap-detect and so replay matches realtime.
//
//	{
//	  "event":  "SESSION_LOGOUT",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42
//	  }
//	}
type SessionLogoutWirePayload struct {
	DeviceEventSeq int64 `json:"deviceEventSeq"`
}

func toSessionLogoutWirePayload(envelope deviceevent.DeviceEvent) any {
	if _, ok := envelope.Payload.(deviceevent.SessionLogoutPayload); !ok {
		return nil
	}
	return response.Success(
		WireEventSessionLogout,
		SessionLogoutWirePayload{DeviceEventSeq: envelope.DeviceSeq},
	)
}

// WireMappings — Phase 3 replay registration.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeSessionLogout,
			DecodePayload: decodeSessionLogoutPayload,
			Transformer:   toSessionLogoutWirePayload,
		},
	}
}

func decodeSessionLogoutPayload(b []byte) (any, error) {
	var p deviceevent.SessionLogoutPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
