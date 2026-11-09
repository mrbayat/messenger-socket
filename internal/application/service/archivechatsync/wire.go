package archivechatsync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireEventArchiveChatSync is the wire `event` for historical
// DeviceEventStore ciphertext rows. Live traffic fans out
// plaintext {chatId, archived, deviceId} from the handler instead.
const WireEventArchiveChatSync = "ARCHIVE_CHAT_SYNC"

// ArchiveChatSyncWirePayload is the client `data` shape for replayed
// pre-cutover ARCHIVE_CHAT_SYNC rows.
type ArchiveChatSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// WireMappings registers replay decode/transform for historical
// ciphertext ARCHIVE_CHAT_SYNC rows still in DeviceEventStore.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{{
		EventType:     deviceevent.EventTypeChatArchived,
		DecodePayload: decodeChatArchivedPayload,
		Transformer:   toArchiveChatSyncWirePayload,
	}}
}

func toArchiveChatSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.ChatArchivedPayload)
	if !ok {
		return nil
	}
	return response.Success(WireEventArchiveChatSync, ArchiveChatSyncWirePayload{
		DeviceEventSeq: envelope.DeviceSeq,
		SenderDeviceID: payload.SenderDeviceID,
		Ciphertext:     payload.Ciphertext,
	})
}

func decodeChatArchivedPayload(b []byte) (any, error) {
	var p deviceevent.ChatArchivedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
