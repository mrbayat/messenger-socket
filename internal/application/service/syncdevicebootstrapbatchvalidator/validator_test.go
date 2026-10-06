package syncdevicebootstrapbatchvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/syncdevicebootstrapbatchvalidator"
)

const (
	validSessionID = "018f1234-5678-7890-abcd-ef1234567890"
	validDeviceID  = "018f1234-5678-7890-abcd-ef1234567891"
	validMessageID = "018f1234-5678-7890-abcd-ef1234567892"
	validChatID    = "0123456789012345678901"
)

func batchIndex(n int) *int { return &n }

func isForward(v bool) *bool   { return &v }
func isOutgoing(v bool) *bool  { return &v }
func timestamp(v int64) *int64 { return &v }

func validMessage() syncdevicebootstrapbatchvalidator.Message {
	return syncdevicebootstrapbatchvalidator.Message{
		MessageID:   validMessageID,
		MessageType: "text",
		IsForward:   isForward(false),
		IsOutgoing:  isOutgoing(true),
		Ciphertext:  "YWJj",
		Timestamp:   timestamp(1),
	}
}

func unread(n int) *int { return &n }

func validPayload() syncdevicebootstrapbatchvalidator.Payload {
	return syncdevicebootstrapbatchvalidator.Payload{
		SessionID:      validSessionID,
		TargetDeviceID: "web-device-1",
		BatchIndex:     batchIndex(1),
		Conversations: []syncdevicebootstrapbatchvalidator.Conversation{
			{
				ConversationID:        validChatID,
				ReceiverUserID:        validDeviceID,
				ReceiverUnreadMessage: unread(0),
				Messages:              []syncdevicebootstrapbatchvalidator.Message{validMessage()},
			},
		},
	}
}

func TestUnit_ValidPayload_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapbatchvalidator.NewService()
	assert.NoError(t, svc.Validate(validPayload()))

	p := validPayload()
	p.Conversations[0].ReceiverUnreadMessage = unread(12)
	assert.NoError(t, svc.Validate(p))
}

func TestUnit_MessageStatus_OptionalAndEnum_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapbatchvalidator.NewService()
	for _, status := range []string{"", "SENT", "DELIVERED", "READ"} {
		t.Run("status_"+status, func(t *testing.T) {
			p := validPayload()
			p.Conversations[0].Messages[0].MessageStatus = status
			assert.NoError(t, svc.Validate(p))
		})
	}
}

func TestUnit_EmptyConversations_ReturnNil(t *testing.T) {
	svc := syncdevicebootstrapbatchvalidator.NewService()
	p := validPayload()
	p.Conversations = nil
	assert.NoError(t, svc.Validate(p))
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := syncdevicebootstrapbatchvalidator.NewService()

	replyTo := "not-uuid"

	cases := []struct {
		name     string
		mutate   func(*syncdevicebootstrapbatchvalidator.Payload)
		contains []string
	}{
		{
			name:     "missing_session_id",
			mutate:   func(p *syncdevicebootstrapbatchvalidator.Payload) { p.SessionID = "" },
			contains: []string{"sessionId: required"},
		},
		{
			name:     "invalid_session_id",
			mutate:   func(p *syncdevicebootstrapbatchvalidator.Payload) { p.SessionID = "bad" },
			contains: []string{"sessionId: must be a valid uuidv7"},
		},
		{
			name:     "missing_target_device_id",
			mutate:   func(p *syncdevicebootstrapbatchvalidator.Payload) { p.TargetDeviceID = "" },
			contains: []string{"targetDeviceId: required"},
		},
		{
			name:     "missing_batch_index",
			mutate:   func(p *syncdevicebootstrapbatchvalidator.Payload) { p.BatchIndex = nil },
			contains: []string{"batchIndex: required"},
		},
		{
			name:     "negative_batch_index",
			mutate:   func(p *syncdevicebootstrapbatchvalidator.Payload) { p.BatchIndex = batchIndex(-1) },
			contains: []string{"batchIndex: must be non-negative"},
		},
		{
			name: "invalid_conversation_id",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].ConversationID = "short"
			},
			contains: []string{"conversations[0].conversationId: below minimum length of 20"},
		},
		{
			name: "missing_receiver_user_id",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].ReceiverUserID = ""
			},
			contains: []string{"conversations[0].receiverUserId: required"},
		},
		{
			name: "invalid_receiver_user_id",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].ReceiverUserID = "bad"
			},
			contains: []string{"conversations[0].receiverUserId: must be a valid uuidv7"},
		},
		{
			name: "missing_receiver_unread_message",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].ReceiverUnreadMessage = nil
			},
			contains: []string{"conversations[0].receiverUnreadMessage: required"},
		},
		{
			name: "negative_receiver_unread_message",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].ReceiverUnreadMessage = unread(-1)
			},
			contains: []string{"conversations[0].receiverUnreadMessage: must be non-negative"},
		},
		{
			name: "missing_message_id",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].MessageID = ""
			},
			contains: []string{"conversations[0].messages[0].messageId: required"},
		},
		{
			name: "invalid_message_type",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].MessageType = "gif"
			},
			contains: []string{"conversations[0].messages[0].messageType: invalid-enum"},
		},
		{
			name: "invalid_message_status",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].MessageStatus = "SEEN"
			},
			contains: []string{"conversations[0].messages[0].messageStatus: invalid-enum"},
		},
		{
			name: "lowercase_message_status",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].MessageStatus = "read"
			},
			contains: []string{"conversations[0].messages[0].messageStatus: invalid-enum"},
		},
		{
			name: "invalid_reply_to_message_id",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].ReplyToMessageID = &replyTo
			},
			contains: []string{"conversations[0].messages[0].replyToMessageId: must be a valid uuidv7"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].Ciphertext = ""
			},
			contains: []string{"conversations[0].messages[0].ciphertext: required"},
		},
		{
			name: "missing_timestamp",
			mutate: func(p *syncdevicebootstrapbatchvalidator.Payload) {
				p.Conversations[0].Messages[0].Timestamp = nil
			},
			contains: []string{"conversations[0].messages[0].timestamp: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
