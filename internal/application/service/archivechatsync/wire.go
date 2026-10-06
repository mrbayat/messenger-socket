package archivechatsync

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
)

// WireEventArchiveChatSync is the value the public wire payload's
// `event` field carries. Same string value as
// deviceevent.EventTypeChatArchived (the substrate's internal
// discriminator); the two are formally independent — the
// substrate enum is for internal classification, this constant is
// the client contract. Mirrors pinchatsync.WireEventPinChatSync.
const WireEventArchiveChatSync = "ARCHIVE_CHAT_SYNC"

// ArchiveChatSyncWirePayload is the PUBLIC, client-facing `data`
// shape for ARCHIVE_CHAT_SYNC. Three fields only — IDENTICAL
// shape to pinchatsync.PinChatSyncWirePayload, only the outer
// `event` name differs (set by the transformer below).
//
// On the wire, this struct lives inside the project-standard
// {event, status, data} outer:
//
//	{
//	  "event":  "ARCHIVE_CHAT_SYNC",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "senderDeviceId": "device_ios_001",
//	    "ciphertext":     "U2FsdGVkX1+..."
//	  }
//	}
//
// FIELD CHOICES (matching pin-chat's wire contract):
//
//   - deviceEventSeq (camelCase): the per-device sequence the
//     DeviceEventStore assigned to this row in AppendBatch (the
//     same seq replay returns). RENAMED from the substrate's
//     internal `device_seq` (snake_case) at the transformer
//     boundary.
//
//   - senderDeviceId: which of the user's devices initiated the
//     archive. Lets each receiving companion device distinguish
//     "another of my devices did this" from rare misdelivery.
//     Sourced from the authenticated session.
//
//   - ciphertext: per-device E2EE payload. The chat being
//     archived is encoded inside; the gateway never decrypts.
type ArchiveChatSyncWirePayload struct {
	DeviceEventSeq int64  `json:"deviceEventSeq"`
	SenderDeviceID string `json:"senderDeviceId"`
	Ciphertext     string `json:"ciphertext"`
}

// toArchiveChatSyncWirePayload is the substrate-to-wire
// transformer for ARCHIVE_CHAT_SYNC. Maps the internal envelope
// to the public {event, status, data} wire shape. Identical
// projection logic to pinchatsync's transformer — only the type
// assertions and wire event name differ.
//
// FIELD MAPPINGS:
//   - envelope.DeviceSeq                  → data.deviceEventSeq (rename)
//   - envelope.Payload.SenderDeviceID     → data.senderDeviceId
//   - envelope.Payload.Ciphertext         → data.ciphertext
//
// DROPPED (internal-only, never leak to clients):
//   - envelope.EventType   (substrate's internal discriminator)
//   - envelope.CreatedAt   (server-side timestamp)
//   - envelope.Metadata    (substrate plumbing)
//   - envelope.Payload.ArchivedAt (intentionally omitted — the
//                                 contract has three fields
//                                 only; clients that need a
//                                 timestamp can extract it from
//                                 the decrypted ciphertext)
//
// Defensive: if the envelope's payload isn't the expected type
// (programmer error — wrong call site), returns nil and the
// substrate logs + skips the emit instead of producing garbage.
func toArchiveChatSyncWirePayload(envelope deviceevent.DeviceEvent) any {
	payload, ok := envelope.Payload.(deviceevent.ChatArchivedPayload)
	if !ok {
		return nil
	}
	return response.Success(
		WireEventArchiveChatSync,
		ArchiveChatSyncWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			SenderDeviceID: payload.SenderDeviceID,
			Ciphertext:     payload.Ciphertext,
		},
	)
}

// WireMappings — Phase 3 replay registration. Aggregated by the
// gateway's wire-transformer-registry bootstrap provider so replay
// reconstructs realtime wire shapes from DeviceEventStore-stored payloads
// using the SAME transformer realtime uses.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeChatArchived,
			DecodePayload: decodeChatArchivedPayload,
			Transformer:   toArchiveChatSyncWirePayload,
		},
	}
}

// decodeChatArchivedPayload deserializes the DeviceEventStore-stored
// BLOB (JSON of the internal ChatArchivedPayload struct) back
// into the same typed value realtime dispatch put in the
// envelope, so the transformer's type-assertion above succeeds
// at replay time.
func decodeChatArchivedPayload(b []byte) (any, error) {
	var p deviceevent.ChatArchivedPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
