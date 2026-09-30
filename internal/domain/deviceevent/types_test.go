package deviceevent

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSocketEventName(t *testing.T) {
	// Deliberately matches the legacy "message" channel.
	assert.Equal(t, "message", SocketEventName)
}

func TestEventTypeWireConstants(t *testing.T) {
	tests := []struct {
		got  EventType
		want string
	}{
		{EventTypeMessageNew, "MESSAGE_NEW"},
		{EventTypeMessageEdit, "MESSAGE_EDIT"},
		{EventTypeMessageDelete, "MESSAGE_DELETE"},
		{EventTypeChatCreated, "CHAT_CREATED"},
		{EventTypeChatUpdated, "CHAT_UPDATED"},
		{EventTypeChatDeleted, "CHAT_DELETED"},
		{EventTypeDirectMessageCleared, "DIRECT_MESSAGE_CLEARED"},
		{EventTypeDirectMessageChatDeleted, "DIRECT_MESSAGE_CHAT_DELETED"},
		{EventTypeDirectMessageDeletedForMe, "DIRECT_MESSAGE_DELETED_FOR_ME"},
		{EventTypeDirectMessageDeletedForEveryone, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE"},
		{EventTypeDirectMessageDelivered, "DIRECT_MESSAGE_DELIVERED"},
		{EventTypeDirectMessageSync, "DIRECT_MESSAGE_SYNC"},
		{EventTypeDirectMessageEdited, "DIRECT_MESSAGE_EDITED"},
		{EventTypeDirectMessageEditSync, "EDIT_DIRECT_MESSAGE_SYNC"},
		{EventTypeDirectMessageDeliveredConfirm, "DIRECT_MESSAGE_DELIVERED_CONFIRM"},
		{EventTypeDirectMessageSeen, "DIRECT_MESSAGE_SEEN"},
		{EventTypeChatPinned, "PIN_CHAT_SYNC"},
		{EventTypeChatArchived, "ARCHIVE_CHAT_SYNC"},
		{EventTypeSessionLogout, "SESSION_LOGOUT"},
		{EventTypeUserSyncContacts, "user:sync:contacts"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			assert.Equal(t, EventType(tt.want), tt.got)
		})
	}
}

func TestEventTypesAreUnique(t *testing.T) {
	all := []EventType{
		EventTypeMessageNew,
		EventTypeMessageEdit,
		EventTypeMessageDelete,
		EventTypeChatCreated,
		EventTypeChatUpdated,
		EventTypeChatDeleted,
		EventTypeDirectMessageCleared,
		EventTypeDirectMessageChatDeleted,
		EventTypeDirectMessageDeletedForMe,
		EventTypeDirectMessageDeletedForEveryone,
		EventTypeDirectMessageDelivered,
		EventTypeDirectMessageSync,
		EventTypeDirectMessageEdited,
		EventTypeDirectMessageEditSync,
		EventTypeDirectMessageDeliveredConfirm,
		EventTypeDirectMessageSeen,
		EventTypeChatPinned,
		EventTypeChatArchived,
		EventTypeSessionLogout,
		EventTypeUserSyncContacts,
	}
	seen := make(map[EventType]struct{}, len(all))
	for _, e := range all {
		_, dup := seen[e]
		assert.False(t, dup, "duplicate event type value: %s", e)
		seen[e] = struct{}{}
	}
}

func TestDeviceEventChatTypeConstants(t *testing.T) {
	assert.Equal(t, ChatType("direct"), ChatTypeDirect)
	assert.Equal(t, ChatType("group"), ChatTypeGroup)
}

func TestDeviceRoom(t *testing.T) {
	tests := []struct {
		name     string
		deviceID string
		want     string
	}{
		{name: "typical", deviceID: "dev123", want: "device:dev123"},
		{name: "empty", deviceID: "", want: "device:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, DeviceRoom(tt.deviceID))
		})
	}
}

func TestDeviceSeqKey(t *testing.T) {
	tests := []struct {
		name     string
		deviceID string
		want     string
	}{
		{name: "typical", deviceID: "dev123", want: "device_seq:dev123"},
		{name: "empty", deviceID: "", want: "device_seq:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, DeviceSeqKey(tt.deviceID))
		})
	}
}

func TestDeviceEventJSONShape(t *testing.T) {
	ev := DeviceEvent{
		DeviceSeq: 42,
		EventType: EventTypeMessageNew,
		Payload:   map[string]any{"chat_id": "c1"},
		CreatedAt: 1700000000000,
	}
	raw, err := json.Marshal(ev)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))

	assert.Equal(t, float64(42), decoded["device_seq"])
	assert.Equal(t, "MESSAGE_NEW", decoded["event_type"])
	assert.Equal(t, float64(1700000000000), decoded["created_at"])
	assert.Contains(t, decoded, "payload")
	// Metadata is omitempty and was nil — must be absent from the wire.
	assert.NotContains(t, decoded, "metadata")
}

func TestDeviceEventMetadataEmittedWhenPresent(t *testing.T) {
	ev := DeviceEvent{
		EventType: EventTypeChatCreated,
		Metadata:  map[string]any{"trace": "abc"},
	}
	raw, err := json.Marshal(ev)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"metadata"`)
}

func TestMessageNewPayloadJSONTags(t *testing.T) {
	p := MessageNewPayload{
		ChatID:         "c1",
		MessageID:      "m1",
		SenderUserID:   "u1",
		SenderDeviceID: "d1",
		Ciphertext:     "cipher",
		SentAt:         123,
	}
	raw, err := json.Marshal(p)
	require.NoError(t, err)
	s := string(raw)
	assert.Contains(t, s, `"chat_id":"c1"`)
	assert.Contains(t, s, `"sender_user_id":"u1"`)
	assert.Contains(t, s, `"sent_at":123`)
	// optional fields omitted when empty
	assert.NotContains(t, s, "reply_to_message_id")
	assert.NotContains(t, s, "is_forward")
}
