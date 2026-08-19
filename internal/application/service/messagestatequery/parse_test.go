package messagestatequery

import (
	"testing"

	"github.com/stretchr/testify/assert"

	domain "socket-gateway-service/internal/domain/messagestate"
)

func TestParseCursors_AggregatesByChatAndSorts(t *testing.T) {
	got := parseCursors(map[string]string{
		"seen:chat-b":      "s2",
		"delivered:chat-a": "d1",
		"seen:chat-a":      "s1",
		"delivered:chat-b": "d2",
		"invalid":          "x",
		"unknown:chat-a":   "y",
	})

	want := []domain.ChatMessageState{
		{ChatID: "chat-a", LastSeenMsgID: "s1", LastDeliveredMsgID: "d1"},
		{ChatID: "chat-b", LastSeenMsgID: "s2", LastDeliveredMsgID: "d2"},
	}
	assert.Equal(t, want, got)
}

func TestParseCursors_EmptyFields_ReturnsEmptySlice(t *testing.T) {
	got := parseCursors(map[string]string{})
	assert.Empty(t, got)
}
