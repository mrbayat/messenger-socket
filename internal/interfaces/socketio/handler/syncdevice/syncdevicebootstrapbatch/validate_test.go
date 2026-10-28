package syncdevicebootstrapbatch

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	validSessionID = "018f1234-5678-7890-abcd-ef1234567890"
	validDeviceID  = "018f1234-5678-7890-abcd-ef1234567891"
	validMessageID = "018f1234-5678-7890-abcd-ef1234567892"
	validChatID    = "0123456789012345678901"
)

func batchIndex(n int) *int { return &n }

func isOutgoing(v bool) *bool  { return &v }
func timestamp(v int64) *int64 { return &v }

func validMessage() batchMessage {
	return batchMessage{
		MessageID:   validMessageID,
		MessageType: "text",
		IsOutgoing:  isOutgoing(true),
		Ciphertext:  "YWJj",
		Timestamp:   timestamp(1),
	}
}

func unread(n int) *int { return &n }

func validPayload() batchPayload {
	return batchPayload{
		SessionID:      validSessionID,
		TargetDeviceID: "web-device-1",
		BatchIndex:     batchIndex(1),
		Conversations: []conversation{
			{
				ConversationID:        validChatID,
				ReceiverUserID:        validDeviceID,
				ReceiverUnreadMessage: unread(0),
				Messages:              []batchMessage{validMessage()},
			},
		},
	}
}

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	assert.NoError(t, validPayload().validate())

	p := validPayload()
	p.Conversations[0].ReceiverUnreadMessage = unread(12)
	assert.NoError(t, p.validate())
}

func TestUnit_FolderIds_OptionalNonEmptyUUIDv7_ReturnNil(t *testing.T) {
	p := validPayload()
	p.Conversations[0].FolderIds = nil
	assert.NoError(t, p.validate())

	p = validPayload()
	p.Conversations[0].FolderIds = []string{validDeviceID}
	assert.NoError(t, p.validate())

	p = validPayload()
	p.Conversations[0].FolderIds = []string{validDeviceID, validMessageID}
	assert.NoError(t, p.validate())
}

func TestUnit_MessageStatus_OptionalAndEnum_ReturnNil(t *testing.T) {
	for _, status := range []string{"", "SENT", "DELIVERED", "READ"} {
		t.Run("status_"+status, func(t *testing.T) {
			p := validPayload()
			p.Conversations[0].Messages[0].MessageStatus = status
			assert.NoError(t, p.validate())
		})
	}
}

func TestUnit_EmptyConversations_ReturnNil(t *testing.T) {
	p := validPayload()
	p.Conversations = nil
	assert.NoError(t, p.validate())
}

func TestUnit_ClientState_OptionalOnBatch1_ReturnNil(t *testing.T) {
	p := validPayload()
	p.BatchIndex = batchIndex(1)
	p.ClientState = &clientState{Folders: "YWJj"}
	assert.NoError(t, p.validate())

	p = validPayload()
	p.BatchIndex = batchIndex(1)
	p.ClientState = &clientState{LockState: "YWJj"}
	assert.NoError(t, p.validate())

	p = validPayload()
	p.BatchIndex = batchIndex(1)
	p.ClientState = &clientState{Folders: "YWJj", LockState: "YWJj"}
	assert.NoError(t, p.validate())
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {

	replyTo := "not-uuid"

	cases := []struct {
		name     string
		mutate   func(*batchPayload)
		contains []string
	}{
		{
			name:     "missing_session_id",
			mutate:   func(p *batchPayload) { p.SessionID = "" },
			contains: []string{"sessionId: required"},
		},
		{
			name:     "invalid_session_id",
			mutate:   func(p *batchPayload) { p.SessionID = "bad" },
			contains: []string{"sessionId: must be a valid uuidv7"},
		},
		{
			name:     "missing_target_device_id",
			mutate:   func(p *batchPayload) { p.TargetDeviceID = "" },
			contains: []string{"targetDeviceId: required"},
		},
		{
			name:     "missing_batch_index",
			mutate:   func(p *batchPayload) { p.BatchIndex = nil },
			contains: []string{"batchIndex: required"},
		},
		{
			name:     "negative_batch_index",
			mutate:   func(p *batchPayload) { p.BatchIndex = batchIndex(-1) },
			contains: []string{"batchIndex: must be non-negative"},
		},
		{
			name: "invalid_conversation_id",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ConversationID = "short"
			},
			contains: []string{"conversations[0].conversationId: below minimum length of 20"},
		},
		{
			name: "missing_receiver_user_id",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ReceiverUserID = ""
			},
			contains: []string{"conversations[0].receiverUserId: required"},
		},
		{
			name: "invalid_receiver_user_id",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ReceiverUserID = "bad"
			},
			contains: []string{"conversations[0].receiverUserId: must be a valid uuidv7"},
		},
		{
			name: "folder_ids_empty_array",
			mutate: func(p *batchPayload) {
				p.Conversations[0].FolderIds = []string{}
			},
			contains: []string{"conversations[0].folderIds: required and must be non-empty"},
		},
		{
			name: "folder_ids_invalid_uuid",
			mutate: func(p *batchPayload) {
				p.Conversations[0].FolderIds = []string{"not-uuid"}
			},
			contains: []string{"conversations[0].folderIds[0]: must be a valid uuidv7"},
		},
		{
			name: "folder_ids_second_invalid",
			mutate: func(p *batchPayload) {
				p.Conversations[0].FolderIds = []string{validDeviceID, "bad"}
			},
			contains: []string{"conversations[0].folderIds[1]: must be a valid uuidv7"},
		},
		{
			name: "missing_receiver_unread_message",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ReceiverUnreadMessage = nil
			},
			contains: []string{"conversations[0].receiverUnreadMessage: required"},
		},
		{
			name: "negative_receiver_unread_message",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ReceiverUnreadMessage = unread(-1)
			},
			contains: []string{"conversations[0].receiverUnreadMessage: must be non-negative"},
		},
		{
			name: "missing_message_id",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageID = ""
			},
			contains: []string{"conversations[0].messages[0].messageId: required"},
		},
		{
			name: "invalid_message_type",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageType = "gif"
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
		},
		{
			name: "invalid_message_status",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageStatus = "SEEN"
			},
			contains: []string{"conversations[0].messages[0].messageStatus: invalid-enum"},
		},
		{
			name: "lowercase_message_status",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageStatus = "read"
			},
			contains: []string{"conversations[0].messages[0].messageStatus: invalid-enum"},
		},
		{
			name: "invalid_reply_to_message_id",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].ReplyToMessageID = &replyTo
			},
			contains: []string{"conversations[0].messages[0].replyToMessageId: must be a valid uuidv7"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].Ciphertext = ""
			},
			contains: []string{"conversations[0].messages[0].ciphertext: required"},
		},
		{
			name: "missing_timestamp",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].Timestamp = nil
			},
			contains: []string{"conversations[0].messages[0].timestamp: required"},
		},
		{
			name: "client_state_not_on_batch_1",
			mutate: func(p *batchPayload) {
				p.BatchIndex = batchIndex(2)
				p.ClientState = &clientState{Folders: "YWJj"}
			},
			contains: []string{"clientState: only allowed on batchIndex 1"},
		},
		{
			name: "client_state_empty",
			mutate: func(p *batchPayload) {
				p.BatchIndex = batchIndex(1)
				p.ClientState = &clientState{}
			},
			contains: []string{"clientState: at least one of folders or lockState is required"},
		},
		{
			name: "client_state_invalid_folders",
			mutate: func(p *batchPayload) {
				p.BatchIndex = batchIndex(1)
				p.ClientState = &clientState{Folders: "not-base64!!!"}
			},
			contains: []string{"clientState.folders: invalid-base64"},
		},
		{
			name: "client_state_invalid_lock_state",
			mutate: func(p *batchPayload) {
				p.BatchIndex = batchIndex(1)
				p.ClientState = &clientState{LockState: "@@@"}
			},
			contains: []string{"clientState.lockState: invalid-base64"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := p.validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
