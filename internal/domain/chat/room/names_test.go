package room

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestDirectChat(t *testing.T) {
	tests := []struct {
		name   string
		chatID string
		userID string
		want   string
	}{
		{name: "typical", chatID: "chat1", userID: "user1", want: "direct:chat:room:chat1:user1"},
		{name: "empty_both", chatID: "", userID: "", want: "direct:chat:room::"},
		{name: "empty_chat", chatID: "", userID: "u", want: "direct:chat:room::u"},
		{name: "empty_user", chatID: "c", userID: "", want: "direct:chat:room:c:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, DirectChat(tt.chatID, tt.userID))
		})
	}
}

func TestUserPersonal(t *testing.T) {
	tests := []struct {
		name   string
		userID string
		want   string
	}{
		{name: "typical", userID: "user1", want: "user:room:user1"},
		{name: "empty", userID: "", want: "user:room:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, UserPersonal(tt.userID))
		})
	}
}

func TestUserDevice(t *testing.T) {
	tests := []struct {
		name     string
		userID   string
		deviceID string
		want     string
	}{
		{name: "typical", userID: "user1", deviceID: "dev1", want: "user:room:user1:device:dev1"},
		{name: "empty_both", userID: "", deviceID: "", want: "user:room::device:"},
		{name: "empty_device", userID: "u", deviceID: "", want: "user:room:u:device:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, UserDevice(tt.userID, tt.deviceID))
		})
	}
}

func TestCall(t *testing.T) {
	tests := []struct {
		name       string
		callRoomID string
		want       string
	}{
		{name: "typical", callRoomID: "room1", want: "call:room:room1"},
		{name: "empty", callRoomID: "", want: "call:room:"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, Call(tt.callRoomID))
		})
	}
}

func TestRoomNameFormatsAreDistinct(t *testing.T) {
	// UserPersonal must not accidentally collide with a UserDevice prefix
	// used elsewhere; guard the shared "user:room:" prefix relationship.
	assert.Equal(t, "user:room:u", UserPersonal("u"))
	assert.Equal(t, "user:room:u:device:d", UserDevice("u", "d"))
	assert.NotEqual(t, UserPersonal("u"), UserDevice("u", "d"))
}
