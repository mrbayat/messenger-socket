package directmessageresponse

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
)

func TestBuild_MapsFields(t *testing.T) {
	env := NewService().Build(directmessage.DirectChatMessagePayload{
		ChatID:    "chat-1",
		MessageID: "client-abc",
	}, "server-msg-1")

	assert.Equal(t, event.DirectMessageSendResponse, env.Event)
	assert.Equal(t, directmessage.StatusSuccess, env.Status)
	assert.Equal(t, "chat-1", env.Data.ChatID)
	assert.Equal(t, "client-abc", env.Data.ClientMessageID, "client id preserved")
	assert.Equal(t, "server-msg-1", env.Data.MessageID, "server id from the caller")
	assert.True(t, env.Data.CanSeen, "canSeen defaults to true")
}

func TestBuild_UsesGivenMessageIDEveryCall(t *testing.T) {
	svc := NewService()

	first := svc.Build(directmessage.DirectChatMessagePayload{ChatID: "c", MessageID: "a"}, "server-x")
	second := svc.Build(directmessage.DirectChatMessagePayload{ChatID: "c", MessageID: "a"}, "server-x")
	other := svc.Build(directmessage.DirectChatMessagePayload{ChatID: "c", MessageID: "b"}, "server-y")

	assert.Equal(t, "server-x", first.Data.MessageID)
	assert.Equal(t, first, second, "same input, same envelope")
	assert.Equal(t, "server-y", other.Data.MessageID)
	assert.Equal(t, "b", other.Data.ClientMessageID)
}
