package syncdevicebootstrapbatch

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func minimalMessageJSON(extra string) string {
	base := `{
		"messageId":"` + validMessageID + `",
		"messageType":"text",
		"isOutgoing":true,
		"ciphertext":"YWJj",
		"timestamp":1`
	if extra != "" {
		base += "," + extra
	}
	return base + `}`
}

func TestBatchMessage_OptionalBools_DefaultFalseWhenOmitted(t *testing.T) {
	var m batchMessage
	require.NoError(t, json.Unmarshal([]byte(minimalMessageJSON("")), &m))
	assert.False(t, m.CanSeen)
	assert.False(t, m.IsForward)
	assert.False(t, m.IsDeleted)

	blob, err := json.Marshal(m)
	require.NoError(t, err)
	s := string(blob)
	assert.NotContains(t, s, "canSeen")
	assert.NotContains(t, s, "isForward")
	assert.NotContains(t, s, "isDeleted")
}

func TestBatchMessage_OptionalBools_ExplicitTruePreserved(t *testing.T) {
	var m batchMessage
	require.NoError(t, json.Unmarshal([]byte(minimalMessageJSON(
		`"canSeen":true,"isForward":true,"isDeleted":true`,
	)), &m))
	assert.True(t, m.CanSeen)
	assert.True(t, m.IsForward)
	assert.True(t, m.IsDeleted)

	blob, err := json.Marshal(m)
	require.NoError(t, err)
	s := string(blob)
	assert.Contains(t, s, `"canSeen":true`)
	assert.Contains(t, s, `"isForward":true`)
	assert.Contains(t, s, `"isDeleted":true`)
}

func TestBatchMessage_OptionalBools_ExplicitFalseOmittedOnRemarshal(t *testing.T) {
	var m batchMessage
	require.NoError(t, json.Unmarshal([]byte(minimalMessageJSON(
		`"canSeen":false,"isForward":false,"isDeleted":false`,
	)), &m))
	assert.False(t, m.CanSeen)
	assert.False(t, m.IsForward)
	assert.False(t, m.IsDeleted)

	blob, err := json.Marshal(m)
	require.NoError(t, err)
	s := string(blob)
	assert.NotContains(t, s, "canSeen")
	assert.NotContains(t, s, "isForward")
	assert.NotContains(t, s, "isDeleted")
}

func TestUnit_MissingIsForwardAndCanSeen_StillValid(t *testing.T) {
	p := validPayload()
	assert.NoError(t, p.validate())
}
