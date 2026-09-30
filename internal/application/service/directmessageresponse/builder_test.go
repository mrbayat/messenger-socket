package directmessageresponse

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/directmessage"
	"socket-gateway-service/internal/domain/event"
)

// seqIDs is a deterministic MessageIDGenerator.
type seqIDs struct {
	mu sync.Mutex
	n  int
}

func (s *seqIDs) NewMessageID() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.n++
	return "server-msg-" + string(rune('0'+s.n))
}

func TestBuild_MapsFieldsAndGeneratesID(t *testing.T) {
	ids := &seqIDs{}
	svc := NewService(ids)

	env := svc.Build(directmessage.DirectChatMessagePayload{
		ChatID:    "chat-1",
		MessageID: "client-abc",
	})

	assert.Equal(t, event.DirectMessageSendResponse, env.Event)
	assert.Equal(t, directmessage.StatusSuccess, env.Status)
	assert.Equal(t, "chat-1", env.Data.ChatID)
	assert.Equal(t, "client-abc", env.Data.ClientMessageID, "client id preserved")
	assert.Equal(t, "server-msg-1", env.Data.MessageID, "server id generated")
	assert.True(t, env.Data.CanSeen, "canSeen defaults to true")
}

func TestBuild_GeneratesFreshIDPerCall(t *testing.T) {
	ids := &seqIDs{}
	svc := NewService(ids)

	first := svc.Build(directmessage.DirectChatMessagePayload{ChatID: "c", MessageID: "a"})
	second := svc.Build(directmessage.DirectChatMessagePayload{ChatID: "c", MessageID: "b"})

	require.NotEqual(t, first.Data.MessageID, second.Data.MessageID)
	// Client ids are independent per request.
	assert.Equal(t, "a", first.Data.ClientMessageID)
	assert.Equal(t, "b", second.Data.ClientMessageID)
}
