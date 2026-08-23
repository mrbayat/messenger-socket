package chattypingstart

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatid"
)

const validReceiverID = "018f1234-5678-7890-abcd-ef1234567890"

func validChatID() string {
	return strings.Repeat("c", chatid.MinLen)
}

func validRequest() Request {
	return Request{
		ChatID:     validChatID(),
		ChatType:   chat.ChatTypeDirect,
		ReceiverID: validReceiverID,
	}
}

func TestRequestValidate_Valid(t *testing.T) {
	req := validRequest()
	require.NoError(t, (&req).Validate())
	assert.Equal(t, chat.MessageTypeText, req.MessageType)
}

func TestRequestValidate_DefaultsMessageTypeToText(t *testing.T) {
	req := validRequest()
	require.NoError(t, (&req).Validate())
	assert.Equal(t, chat.MessageTypeText, req.MessageType)
}

func TestRequestValidate_ExplicitMessageType(t *testing.T) {
	req := validRequest()
	req.MessageType = chat.MessageTypeImage
	require.NoError(t, (&req).Validate())
	assert.Equal(t, chat.MessageTypeImage, req.MessageType)
}

func TestRequestValidate_Invalid(t *testing.T) {
	cases := []struct {
		name     string
		mutate   func(*Request)
		contains []string
	}{
		{
			name:     "empty_chat_id",
			mutate:   func(r *Request) { r.ChatID = "" },
			contains: []string{"chatId: required"},
		},
		{
			name:     "chat_id_below_min",
			mutate:   func(r *Request) { r.ChatID = strings.Repeat("a", chatid.MinLen-1) },
			contains: []string{"chatId: below minimum length of 20"},
		},
		{
			name:     "chat_id_over_max",
			mutate:   func(r *Request) { r.ChatID = strings.Repeat("a", chatid.MaxLen+1) },
			contains: []string{"chatId: exceeds maximum length of 100"},
		},
		{
			name:     "invalid_chat_type",
			mutate:   func(r *Request) { r.ChatType = chat.ChatType("INVALID") },
			contains: []string{"chat: invalid chat type"},
		},
		{
			name:     "empty_receiver_id",
			mutate:   func(r *Request) { r.ReceiverID = "" },
			contains: []string{"receiverId: required"},
		},
		{
			name:     "invalid_receiver_id",
			mutate:   func(r *Request) { r.ReceiverID = "not-uuid" },
			contains: []string{"receiverId: must be a valid uuidv7"},
		},
		{
			name:     "invalid_message_type",
			mutate:   func(r *Request) { r.MessageType = chat.MessageType("sticker") },
			contains: []string{"chat: invalid message type"},
		},
		{
			name: "multiple_violations",
			mutate: func(r *Request) {
				r.ChatID = ""
				r.ReceiverID = "bad"
				r.MessageType = chat.MessageType("bad")
			},
			contains: []string{
				"chatId: required",
				"receiverId: must be a valid uuidv7",
				"chat: invalid message type",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := validRequest()
			tc.mutate(&req)
			err := (&req).Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
