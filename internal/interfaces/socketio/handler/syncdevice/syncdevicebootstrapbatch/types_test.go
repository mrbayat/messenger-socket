package syncdevicebootstrapbatch

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBatchMessage_CanSeen_DefaultsTrueWhenOmitted(t *testing.T) {
	var m batchMessage
	err := json.Unmarshal([]byte(`{
		"messageId":"`+validMessageID+`",
		"messageType":"text",
		"isForward":false,
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1
	}`), &m)
	require.NoError(t, err)
	assert.True(t, m.CanSeen)
}

func TestBatchMessage_CanSeen_ExplicitFalsePreserved(t *testing.T) {
	var m batchMessage
	err := json.Unmarshal([]byte(`{
		"messageId":"`+validMessageID+`",
		"messageType":"text",
		"isForward":false,
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1,
		"canSeen":false
	}`), &m)
	require.NoError(t, err)
	assert.False(t, m.CanSeen)
}

func TestBatchMessage_CanSeen_PersistsAfterRemarshal(t *testing.T) {
	raw := []byte(`{
		"messageId":"` + validMessageID + `",
		"messageType":"text",
		"isForward":false,
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1
	}`)
	var m batchMessage
	require.NoError(t, json.Unmarshal(raw, &m))
	blob, err := json.Marshal(m)
	require.NoError(t, err)
	assert.Contains(t, string(blob), `"canSeen":true`)
}

func TestBatchMessage_IsDeleted_DefaultsFalseWhenOmitted(t *testing.T) {
	var m batchMessage
	err := json.Unmarshal([]byte(`{
		"messageId":"`+validMessageID+`",
		"messageType":"text",
		"isForward":false,
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1
	}`), &m)
	require.NoError(t, err)
	assert.False(t, m.IsDeleted)
	blob, err := json.Marshal(m)
	require.NoError(t, err)
	assert.NotContains(t, string(blob), "isDeleted")
}

func TestBatchMessage_IsDeleted_ExplicitTruePreserved(t *testing.T) {
	var m batchMessage
	err := json.Unmarshal([]byte(`{
		"messageId":"`+validMessageID+`",
		"messageType":"text",
		"isForward":false,
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1,
		"isDeleted":true
	}`), &m)
	require.NoError(t, err)
	assert.True(t, m.IsDeleted)
	blob, err := json.Marshal(m)
	require.NoError(t, err)
	assert.Contains(t, string(blob), `"isDeleted":true`)
}
