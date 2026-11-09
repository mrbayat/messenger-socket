package pinchatsync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireEventPinChatSync is the wire `event` for historical
// DeviceEventStore ciphertext rows. Live traffic fans out
// plaintext {chatId, pinned, deviceId} from the handler instead.
const WireEventPinChatSync = "PIN_CHAT_SYNC"

// PinChatSyncWirePayload is the client `data` shape for replayed
// pre-cutover PIN_CHAT_SYNC rows.
type PinChatSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// WireMappings registers replay decode/transform for historical
// ciphertext PIN_CHAT_SYNC rows still in DeviceEventStore.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{{
		EventType:     deviceevent.EventTypeChatPinned,
		DecodePayload: decodeChatPinnedPayload,
		Transformer:   toPinChatSyncWirePayload,
	}}
}

func toPinChatSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.ChatPinnedPayload)
	if !ok {
		return nil
	}
	return response.Success(WireEventPinChatSync, PinChatSyncWirePayload{
		DeviceEventSeq: envelope.DeviceSeq,
		SenderDeviceID: payload.SenderDeviceID,
		Ciphertext:     payload.Ciphertext,
	})
}

func decodeChatPinnedPayload(b []byte) (any, error) {
	var p deviceevent.ChatPinnedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
