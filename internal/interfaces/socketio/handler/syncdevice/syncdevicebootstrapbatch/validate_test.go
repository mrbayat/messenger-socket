package syncdevicebootstrapbatch

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat"
)

const (
	validSessionID = "018f1234-5678-7890-abcd-ef1234567890"
	validDeviceID  = "018f1234-5678-7890-abcd-ef1234567891"
	validMessageID = "018f1234-5678-7890-abcd-ef1234567892"
	validChatID    = "0123456789012345678901"

	// GROUP messages are identified by TIMEUUID (UUID v1).
	validGroupMessageID      = "5c1f3a22-b81d-11f1-9a3e-4d2c8e7f1a90"
	validGroupReplyMessageID = "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90"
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

func validGroupConversation() conversation {
	return conversation{
		ConversationID: validChatID,
		ChatType:       chat.ChatTypeGroup,
		Messages: []batchMessage{{
			MessageID:   validGroupMessageID,
			MessageType: "1",
			IsOutgoing:  isOutgoing(true),
			Ciphertext:  "YWJj",
			Timestamp:   timestamp(1),
		}},
	}
}

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	assert.NoError(t, validPayload().validate())

	p := validPayload()
	p.Conversations[0].ReceiverUnreadMessage = unread(12)
	assert.NoError(t, p.validate())
}

func TestUnit_ChatType_ExplicitDirect_ReturnNil(t *testing.T) {
	p := validPayload()
	p.Conversations[0].ChatType = chat.ChatTypeDirect
	assert.NoError(t, p.validate())
}

func TestUnit_ChatType_GroupWithoutReceiverFields_ReturnNil(t *testing.T) {
	// GROUP: receiverUserId and receiverUnreadMessage may be omitted.
	p := validPayload()
	p.Conversations[0] = validGroupConversation()
	assert.NoError(t, p.validate())
}

func TestUnit_ChatType_GroupWithReceiverFields_ReturnNil(t *testing.T) {
	// GROUP: both fields stay allowed when sent with valid values.
	p := validPayload()
	c := validGroupConversation()
	c.ReceiverUserID = validDeviceID
	c.ReceiverUnreadMessage = unread(3)
	p.Conversations[0] = c
	assert.NoError(t, p.validate())
}

func TestUnit_SystemPayload_GroupObject_ReturnNil(t *testing.T) {
	for name, raw := range map[string]string{
		"object":             `{"action":"pin","actor":"018f"}`,
		"empty_object":       `{}`,
		"leading_whitespace": "  \n\t{\"a\":1}",
		"explicit_null":      `null`,
		"null_whitespace":    " \n null",
	} {
		t.Run(name, func(t *testing.T) {
			p := validPayload()
			c := validGroupConversation()
			c.Messages[0].SystemPayload = []byte(raw)
			p.Conversations[0] = c
			assert.NoError(t, p.validate())
		})
	}
}

func TestUnit_SystemPayload_GroupNonObject_ReturnError(t *testing.T) {
	for name, raw := range map[string]string{
		"array":      `[1,2]`,
		"string":     `"pin"`,
		"number":     `42`,
		"bool":       `true`,
		"null_affix": `nullx`,
	} {
		t.Run(name, func(t *testing.T) {
			p := validPayload()
			c := validGroupConversation()
			c.Messages[0].SystemPayload = []byte(raw)
			p.Conversations[0] = c
			err := p.validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, "conversations[0].messages[0].systemPayload: must be an object")
		})
	}
}

func TestUnit_SystemPayload_OnDirect_IsNotValidated(t *testing.T) {
	// Non-GROUP: systemPayload is not processed, so even a non-object
	// value is not a validation error (the handler strips the field).
	for name, raw := range map[string]string{
		"object":     `{"a":1}`,
		"non_object": `[1,2]`,
	} {
		t.Run(name, func(t *testing.T) {
			p := validPayload()
			p.Conversations[0].Messages[0].SystemPayload = []byte(raw)
			assert.NoError(t, p.validate())
		})
	}
}

func TestUnit_GroupMessageIDs_TIMEUUID_ReturnNil(t *testing.T) {
	p := validPayload()
	c := validGroupConversation()
	replyTo := validGroupReplyMessageID
	c.Messages[0].ReplyToMessageID = &replyTo
	p.Conversations[0] = c
	assert.NoError(t, p.validate())

	// An empty replyToMessageId stays allowed on GROUP too.
	empty := ""
	p.Conversations[0].Messages[0].ReplyToMessageID = &empty
	assert.NoError(t, p.validate())
}

func TestUnit_ChatType_GroupMessageKinds_ReturnNil(t *testing.T) {
	for _, kind := range []flexString{"1", "2", "3", "4"} {
		t.Run(string(kind), func(t *testing.T) {
			p := validPayload()
			c := validGroupConversation()
			c.Messages[0].MessageType = kind
			p.Conversations[0] = c
			assert.NoError(t, p.validate())
		})
	}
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
	p.ClientState = &clientState{LockState: "YWJj"}
	assert.NoError(t, p.validate())
}

func TestUnit_ClientState_EmptyLockState_ReturnNil(t *testing.T) {
	p := validPayload()
	p.BatchIndex = batchIndex(1)
	p.ClientState = &clientState{}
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
			name: "invalid_chat_type",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ChatType = chat.ChatType("SUPERGROUP")
			},
			contains: []string{"conversations[0].chatType: invalid-enum"},
		},
		{
			name: "channel_chat_type_not_accepted",
			mutate: func(p *batchPayload) {
				p.Conversations[0].ChatType = chat.ChatTypeChannel
			},
			contains: []string{"conversations[0].chatType: invalid-enum"},
		},
		{
			name: "group_invalid_receiver_user_id_when_sent",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.ReceiverUserID = "bad"
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].receiverUserId: must be a valid uuidv7"},
		},
		{
			name: "group_negative_receiver_unread_message_when_sent",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.ReceiverUnreadMessage = unread(-1)
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].receiverUnreadMessage: must be non-negative"},
		},
		{
			name: "group_direct_word_message_type_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageType = "text"
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
		},
		{
			name: "group_out_of_range_kind_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageType = "5"
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
		},
		{
			name: "group_zero_kind_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageType = "0"
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
		},
		{
			name: "group_missing_message_type",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageType = ""
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageType: required"},
		},
		{
			name: "group_uuidv7_message_id_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageID = validMessageID
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageId: must be a valid timeuuid"},
		},
		{
			name: "group_missing_message_id",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageID = ""
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageId: required"},
		},
		{
			name: "group_uppercase_timeuuid_message_id_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				c.Messages[0].MessageID = "5C1F3A22-B81D-11F1-9A3E-4D2C8E7F1A90"
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].messageId: must be a valid timeuuid"},
		},
		{
			name: "group_uuidv7_reply_to_message_id_rejected",
			mutate: func(p *batchPayload) {
				c := validGroupConversation()
				replyTo := validMessageID
				c.Messages[0].ReplyToMessageID = &replyTo
				p.Conversations[0] = c
			},
			contains: []string{"conversations[0].messages[0].replyToMessageId: must be a valid timeuuid"},
		},
		{
			name: "direct_timeuuid_message_id_rejected",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageID = validGroupMessageID
			},
			contains: []string{"conversations[0].messages[0].messageId: must be a valid uuidv7"},
		},
		{
			name: "direct_timeuuid_reply_to_message_id_rejected",
			mutate: func(p *batchPayload) {
				replyTo := validGroupMessageID
				p.Conversations[0].Messages[0].ReplyToMessageID = &replyTo
			},
			contains: []string{"conversations[0].messages[0].replyToMessageId: must be a valid uuidv7"},
		},
		{
			name: "direct_group_kind_message_type_rejected",
			mutate: func(p *batchPayload) {
				p.Conversations[0].Messages[0].MessageType = "1"
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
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
				p.ClientState = &clientState{LockState: "YWJj"}
			},
			contains: []string{"clientState: only allowed on batchIndex 1"},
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
