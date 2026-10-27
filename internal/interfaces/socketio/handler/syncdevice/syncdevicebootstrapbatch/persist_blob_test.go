package syncdevicebootstrapbatch

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestMarshalBatchBlob_WithoutClientState_IsBareArray(t *testing.T) {
	convs := []conversation{{
		ConversationID:        validChatID,
		ReceiverUserID:        validDeviceID,
		ReceiverUnreadMessage: unread(0),
		Messages:              []batchMessage{validMessage()},
	}}
	blob, err := marshalBatchBlob(convs, nil)
	require.NoError(t, err)
	assert.Equal(t, byte('['), blob[0])

	var decoded []conversation
	require.NoError(t, json.Unmarshal(blob, &decoded))
	require.Len(t, decoded, 1)
	assert.Equal(t, validChatID, decoded[0].ConversationID)
}

func TestMarshalBatchBlob_WithClientState_WrapsObject(t *testing.T) {
	convs := []conversation{}
	state := &clientState{Folders: "YWJj", LockState: "YWJj"}
	blob, err := marshalBatchBlob(convs, state)
	require.NoError(t, err)
	assert.Equal(t, byte('{'), blob[0])

	var wrap persistedBatchBlob
	require.NoError(t, json.Unmarshal(blob, &wrap))
	assert.NotNil(t, wrap.ClientState)
	assert.Equal(t, "YWJj", wrap.ClientState.Folders)
	assert.Equal(t, "YWJj", wrap.ClientState.LockState)
	assert.NotNil(t, wrap.Conversations)
}
