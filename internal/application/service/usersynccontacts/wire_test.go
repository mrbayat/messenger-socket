package usersynccontacts

import (
	"encoding/json"
	"sort"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/deviceevent"
	"socket-gateway-service/internal/domain/event"
	domainresponse "socket-gateway-service/internal/domain/response"
)

func sampleContacts() []deviceevent.UserSyncContact {
	return []deviceevent.UserSyncContact{
		{ContactUserID: "c1", DirectChatID: "chat1", ContactPhone: "+1", ContactDisplayName: "Ada"},
	}
}

func samplePayload() deviceevent.UserSyncContactsPayload {
	return deviceevent.UserSyncContactsPayload{
		Contacts:       sampleContacts(),
		RemoveContacts: []string{"c9"},
		ChangeType:     "sync",
	}
}

func TestToUserSyncContactsWirePayload(t *testing.T) {
	got := toUserSyncContactsWirePayload(deviceevent.DeviceEvent{
		DeviceSeq: 7,
		EventType: deviceevent.EventTypeUserSyncContacts,
		Payload:   samplePayload(),
	})
	ack, ok := got.(domainresponse.ResponsePayload[UserSyncContactsWirePayload])
	require.True(t, ok)
	assert.Equal(t, event.UserSyncContacts, ack.Event)
	assert.Equal(t, domainresponse.StatusSuccess, ack.Status)
	assert.Equal(t, int64(7), ack.Data.DeviceEventSeq)
	assert.Equal(t, sampleContacts(), ack.Data.Contacts)
	assert.Equal(t, []string{"c9"}, ack.Data.RemoveContacts)
	assert.Equal(t, "sync", ack.Data.ChangeType)
}

func TestToUserSyncContactsWirePayload_WireFields(t *testing.T) {
	got := toUserSyncContactsWirePayload(deviceevent.DeviceEvent{
		DeviceSeq: 1,
		Payload:   samplePayload(),
	})
	raw, err := json.Marshal(got)
	require.NoError(t, err)

	var body struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	require.NoError(t, json.Unmarshal(raw, &body))
	keys := make([]string, 0, len(body.Data))
	for k := range body.Data {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	assert.Equal(t, []string{"changeType", "contacts", "deviceEventSeq", "removeContacts"}, keys)
	assert.JSONEq(t, `["c9"]`, string(body.Data["removeContacts"]))
	assert.JSONEq(t, `"sync"`, string(body.Data["changeType"]))

	var contacts []map[string]any
	require.NoError(t, json.Unmarshal(body.Data["contacts"], &contacts))
	require.Len(t, contacts, 1)
	assert.Equal(t, map[string]any{
		"contactUserId":      "c1",
		"directChatId":       "chat1",
		"contactPhone":       "+1",
		"contactDisplayName": "Ada",
	}, contacts[0])
}

func TestToUserSyncContactsWirePayload_NilLists_EmitEmptyArrays(t *testing.T) {
	got := toUserSyncContactsWirePayload(deviceevent.DeviceEvent{
		Payload: deviceevent.UserSyncContactsPayload{},
	})
	raw, err := json.Marshal(got)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"contacts":[]`)
	assert.Contains(t, string(raw), `"removeContacts":[]`)
	assert.Contains(t, string(raw), `"changeType":""`)
}

func TestDecodeUserSyncContactsPayload_LegacyRowWithoutNewFields(t *testing.T) {
	decoded, err := decodeUserSyncContactsPayload([]byte(`{"contacts":[{"contactUserId":"c1"}]}`))
	require.NoError(t, err)
	wire := toUserSyncContactsWirePayload(deviceevent.DeviceEvent{DeviceSeq: 2, Payload: decoded})
	ack, ok := wire.(domainresponse.ResponsePayload[UserSyncContactsWirePayload])
	require.True(t, ok)
	assert.Equal(t, []deviceevent.UserSyncContact{{ContactUserID: "c1"}}, ack.Data.Contacts)
	assert.Equal(t, []string{}, ack.Data.RemoveContacts)
	assert.Equal(t, "", ack.Data.ChangeType)
}

func TestToUserSyncContactsWirePayload_WrongPayload_ReturnsNil(t *testing.T) {
	assert.Nil(t, toUserSyncContactsWirePayload(deviceevent.DeviceEvent{
		Payload: deviceevent.ChatPinnedPayload{},
	}))
}

func TestDecodeUserSyncContactsPayload_InvalidJSON(t *testing.T) {
	_, err := decodeUserSyncContactsPayload([]byte(`not-json`))
	require.Error(t, err)
}

func TestWireMappings_RoundTrip(t *testing.T) {
	mappings := WireMappings()
	require.Len(t, mappings, 1)
	assert.Equal(t, deviceevent.EventTypeUserSyncContacts, mappings[0].EventType)

	raw, err := json.Marshal(samplePayload())
	require.NoError(t, err)
	decoded, err := mappings[0].DecodePayload(raw)
	require.NoError(t, err)

	wire := mappings[0].Transformer(deviceevent.DeviceEvent{
		DeviceSeq: 3,
		Payload:   decoded,
	})
	ack, ok := wire.(domainresponse.ResponsePayload[UserSyncContactsWirePayload])
	require.True(t, ok)
	assert.Equal(t, int64(3), ack.Data.DeviceEventSeq)
	assert.Equal(t, sampleContacts(), ack.Data.Contacts)
	assert.Equal(t, []string{"c9"}, ack.Data.RemoveContacts)
	assert.Equal(t, "sync", ack.Data.ChangeType)
}
