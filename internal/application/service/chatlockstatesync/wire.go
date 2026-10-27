package chatlockstatesync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireEventChatLockStateSync is the public wire `event` for
// companion fanout / replay. Same string as
// deviceevent.EventTypeChatLockStateSynced. Distinct from the
// inbound Socket.IO name chat:lock:state.
const WireEventChatLockStateSync = "chat:lock:state:sync"

// ChatLockStateSyncWirePayload is the PUBLIC client-facing `data`
// shape for chat:lock:state:sync — three fields only, identical
// to chatfoldersync.ChatFolderSyncWirePayload aside from the
// outer event name:
//
//	{
//	  "event":  "chat:lock:state:sync",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "senderDeviceId": "...",
//	    "ciphertext":     "..."
//	  }
//	}
//
// SyncedAt is kept on the internal payload and dropped here.
type ChatLockStateSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// toChatLockStateSyncWirePayload maps the internal envelope to the
// public {event, status, data} wire shape. Returns nil if the
// payload type is unexpected so the substrate can skip the emit.
func toChatLockStateSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.ChatLockStateSyncedPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventChatLockStateSync,
		ChatLockStateSyncWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			SenderDeviceID: payload.SenderDeviceID,
			Ciphertext:     payload.Ciphertext,
		},
	)
}

// WireMappings registers replay reconstruction for
// EventTypeChatLockStateSynced using the same transformer
// realtime emit uses.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeChatLockStateSynced,
			DecodePayload: decodeChatLockStateSyncedPayload,
			Transformer:   toChatLockStateSyncWirePayload,
		},
	}
}

func decodeChatLockStateSyncedPayload(b []byte) (any, error) {
	var p deviceevent.ChatLockStateSyncedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
