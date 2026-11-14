package deviceevent

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEventTypeWireConstants(t *testing.T) {
	tests := []struct {
		got  EventType
		want string
	}{
		{EventTypeDirectMessageCleared, "DIRECT_MESSAGE_CLEARED"},
		{EventTypeDirectMessageChatDeleted, "DIRECT_MESSAGE_CHAT_DELETED"},
		{EventTypeDirectMessageDeletedForMe, "DIRECT_MESSAGE_DELETED_FOR_ME"},
		{EventTypeDirectMessageDeletedForEveryone, "DIRECT_MESSAGE_DELETED_FOR_EVERYONE"},
		{EventTypeDirectMessageDelivered, "DIRECT_MESSAGE_DELIVERED"},
		{EventTypeDirectMessageSync, "DIRECT_MESSAGE_SYNC"},
		{EventTypeDirectMessageEdited, "DIRECT_MESSAGE_EDITED"},
		{EventTypeDirectMessageEditSync, "EDIT_DIRECT_MESSAGE_SYNC"},
		{EventTypeChatPinned, "PIN_CHAT_SYNC"},
		{EventTypeChatArchived, "ARCHIVE_CHAT_SYNC"},
		{EventTypeChatFolderSynced, "chat:folder:sync"},
		{EventTypeChatLockStateSynced, "chat:lock:state:sync"},
		{EventTypeSessionLogout, "SESSION_LOGOUT"},
		{EventTypeUserSyncContacts, "user:sync:contacts"},
		{EventTypeGroupMessageDelivered, "group:message:delivered"},
		{EventTypeGroupMessageRead, "group:message:read"},
		{EventTypeCallIncoming, "call:incoming"},
		{EventTypeCallIncomingOffline, "call:incoming:offline"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			assert.Equal(t, EventType(tt.want), tt.got)
		})
	}
}

func TestEventTypesAreUnique(t *testing.T) {
	all := []EventType{
		EventTypeDirectMessageCleared,
		EventTypeDirectMessageChatDeleted,
		EventTypeDirectMessageDeletedForMe,
		EventTypeDirectMessageDeletedForEveryone,
		EventTypeDirectMessageDelivered,
		EventTypeDirectMessageSync,
		EventTypeDirectMessageEdited,
		EventTypeDirectMessageEditSync,
		EventTypeChatPinned,
		EventTypeChatArchived,
		EventTypeChatFolderSynced,
		EventTypeChatLockStateSynced,
		EventTypeSessionLogout,
		EventTypeUserSyncContacts,
		EventTypeGroupMessageDelivered,
		EventTypeGroupMessageRead,
		EventTypeCallIncoming,
		EventTypeCallIncomingOffline,
	}
	seen := make(map[EventType]struct{}, len(all))
	for _, e := range all {
		_, dup := seen[e]
		assert.False(t, dup, "duplicate event type value: %s", e)
		seen[e] = struct{}{}
	}
}

func TestDeviceEventJSONShape(t *testing.T) {
	ev := DeviceEvent{
		DeviceSeq: 42,
		EventType: EventTypeSessionLogout,
		Payload:   map[string]any{"chat_id": "c1"},
		CreatedAt: 1700000000000,
	}
	raw, err := json.Marshal(ev)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(raw, &decoded))

	assert.Equal(t, float64(42), decoded["device_seq"])
	assert.Equal(t, "SESSION_LOGOUT", decoded["event_type"])
	assert.Equal(t, float64(1700000000000), decoded["created_at"])
	assert.Contains(t, decoded, "payload")
	// Metadata is omitempty and was nil — must be absent from the wire.
	assert.NotContains(t, decoded, "metadata")
}

func TestDeviceEventMetadataEmittedWhenPresent(t *testing.T) {
	ev := DeviceEvent{
		EventType: EventTypeChatPinned,
		Metadata:  map[string]any{"trace": "abc"},
	}
	raw, err := json.Marshal(ev)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"metadata"`)
}
