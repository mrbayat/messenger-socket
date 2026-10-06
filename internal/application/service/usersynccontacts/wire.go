package usersynccontacts

import (
	"encoding/json"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/service/wiretransformerregistry"
	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
)

// WireEventUserSyncContacts is the public `event` field. Same string
// as deviceevent.EventTypeUserSyncContacts and event.UserSyncContacts;
// the transformer fully controls the wire name.
const WireEventUserSyncContacts = event.UserSyncContacts

// UserSyncContactsWirePayload is the public `data` shape for
// user:sync:contacts. `contacts` is the Kafka newContacts list;
// `removeContacts` and `changeType` are forwarded verbatim. deviceEventSeq is added
// at the transformer boundary so the client can gap-detect and so
// replay matches realtime. Both arrays are always present ([] when
// empty); changeType is "" for rows persisted before it existed.
//
//	{
//	  "event":  "user:sync:contacts",
//	  "status": "success",
//	  "data": {
//	    "deviceEventSeq": 42,
//	    "contacts": [
//	      {"contactUserId": "...", "directChatId": "...", "contactPhone": "...", "contactDisplayName": "..."}
//	    ],
//	    "removeContacts": ["..."],
//	    "changeType": "..."
//	  }
//	}
type UserSyncContactsWirePayload struct {
	DeviceEventSeq int64                         `json:"deviceEventSeq"`
	Contacts       []deviceevent.UserSyncContact `json:"contacts"`
	RemoveContacts []string                      `json:"removeContacts"`
	ChangeType     string                        `json:"changeType"`
}

func toUserSyncContactsWirePayload(envelope deviceevent.DeviceEvent) any {
	p, ok := envelope.Payload.(deviceevent.UserSyncContactsPayload)
	if !ok {
		return nil
	}
	contacts := p.Contacts
	if contacts == nil {
		contacts = []deviceevent.UserSyncContact{}
	}
	removeContacts := p.RemoveContacts
	if removeContacts == nil {
		removeContacts = []string{}
	}
	return response.Success(
		WireEventUserSyncContacts,
		UserSyncContactsWirePayload{
			DeviceEventSeq: envelope.DeviceSeq,
			Contacts:       contacts,
			RemoveContacts: removeContacts,
			ChangeType:     p.ChangeType,
		},
	)
}

// WireMappings — Phase 3 replay registration.
func WireMappings() []wiretransformerregistry.Mapping {
	return []wiretransformerregistry.Mapping{
		{
			EventType:     deviceevent.EventTypeUserSyncContacts,
			DecodePayload: decodeUserSyncContactsPayload,
			Transformer:   toUserSyncContactsWirePayload,
		},
	}
}

func decodeUserSyncContactsPayload(b []byte) (any, error) {
	var p deviceevent.UserSyncContactsPayload
	if err := json.Unmarshal(b, &p); err != nil {
		return nil, err
	}
	return p, nil
}
