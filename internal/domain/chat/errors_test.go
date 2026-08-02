package chat

import (
	"errors"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestChatErrorMessages(t *testing.T) {
	assert.Equal(t, "chat: empty user id", ErrEmptyUserID.Error())
	assert.Equal(t, "chat: empty chat id", ErrEmptyChatID.Error())
	assert.Equal(t, "chat: empty device id", ErrEmptyDeviceID.Error())
	assert.Equal(t, "chat: empty receiver id (required for DIRECT)", ErrEmptyReceiverID.Error())
	assert.Equal(t, "chat: invalid chat type", ErrInvalidChatType.Error())
	assert.Equal(t, "chat: invalid message type", ErrInvalidMessageType.Error())
	assert.Equal(t, "chat: chat type not supported", ErrChatTypeNotSupported.Error())
}

func TestChatErrorsAreDistinct(t *testing.T) {
	all := []error{
		ErrEmptyUserID,
		ErrEmptyChatID,
		ErrEmptyDeviceID,
		ErrEmptyReceiverID,
		ErrInvalidChatType,
		ErrInvalidMessageType,
		ErrChatTypeNotSupported,
	}
	for i := range all {
		for j := range all {
			if i == j {
				continue
			}
			assert.False(t, errors.Is(all[i], all[j]),
				"sentinels %d and %d must be distinct", i, j)
		}
	}
}

func TestChatErrorsMatchThroughWrapping(t *testing.T) {
	wrapped := fmt.Errorf("validate: %w", ErrInvalidChatType)
	assert.True(t, errors.Is(wrapped, ErrInvalidChatType))
	assert.False(t, errors.Is(wrapped, ErrInvalidMessageType))
}
