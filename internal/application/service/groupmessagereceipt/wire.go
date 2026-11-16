package groupmessagereceipt

import (
	"encoding/json"
	"time"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
)

// GroupMessageReceiptWirePayload is the public `data` shape for
// group:message:delivered:sync and group:message:read:sync.
// deviceEventSeq is added at the transformer boundary so the client
// can gap-detect and so replay matches realtime. timestamp is RFC3339
// from the stored Unix-ms value.
//
//	{
//	  "event":  "group:message:delivered:sync" | "group:message:read:sync",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "groupId": "...",
//	    "messageId": "...",
//	    "status": 1,
//	    "expectedRecipientCount": 2,
//	    "timestamp": "2026-11-14T10:15:30.123Z"
//	  }
//	}
type GroupMessageReceiptWirePayload struct {
	DeviceEventSeq         int64     `json:"deviceEventSeq"`
	GroupID                string    `json:"groupId"`
	MessageID              string    `json:"messageId"`
	Status                 uint8     `json:"status"`
	ExpectedRecipientCount int       `json:"expectedRecipientCount"`
	Timestamp              time.Time `json:"timestamp"`
}

func toGroupMessageReceiptWirePayload(envelope deviceevent.DeviceEvent) any {
	p, ok := envelope.Payload.(deviceevent.GroupMessageReceiptPayload)
	if !ok {
		return nil
	}
	wireEvent := wireEventFor(envelope.EventType)
	if wireEvent == "" {
		return nil
	}
	var ts time.Time
	if p.TimestampMs > 0 {
		ts = time.UnixMilli(p.TimestampMs).UTC()
	}
	return response.Success(
		wireEvent,
		GroupMessageReceiptWirePayload{
			DeviceEventSeq:         envelope.DeviceSeq,
			GroupID:                p.GroupID,
			MessageID:              p.MessageID,
			Status:                 p.Status,
			ExpectedRecipientCount: p.ExpectedRecipientCount,
			Timestamp:              ts,
		},
	)
}

func wireEventFor(eventType deviceevent.EventType) string {
	switch eventType {
	case deviceevent.EventTypeGroupMessageDelivered:
		return event.GroupMessageDeliveredSync
	case deviceevent.EventTypeGroupMessageRead:
		return event.GroupMessageReadSync
	default:
		return ""
	}
}

// WireMappings — Phase 3 replay registration for both receipt ticks.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		receiptMapping(deviceevent.EventTypeGroupMessageDelivered),
		receiptMapping(deviceevent.EventTypeGroupMessageRead),
	}
}

func receiptMapping(eventType deviceevent.EventType) wiretransformerregistry.Mapping {
	return wiretransformerregistry.Mapping{
		EventType:     eventType,
		DecodePayload: decodeGroupMessageReceiptPayload,
		Transformer:   toGroupMessageReceiptWirePayload,
	}
}

func decodeGroupMessageReceiptPayload(b []byte) (any, error) {
	var p deviceevent.GroupMessageReceiptPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
