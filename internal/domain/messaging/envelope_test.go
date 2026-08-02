package messaging

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type samplePayload struct {
	UserID string `json:"userId"`
	Count  int    `json:"count"`
}

func TestDecodeEnvelopeValid(t *testing.T) {
	raw := []byte(`{
		"id": "evt-1",
		"action": "user.updated",
		"data": {"userId": "u1", "count": 3},
		"timestamp": "2024-01-01T00:00:00Z",
		"metadata": {"service": "profile", "version": "v2"}
	}`)

	env, err := DecodeEnvelope[samplePayload](raw)
	require.NoError(t, err)
	assert.Equal(t, "evt-1", env.ID)
	assert.Equal(t, "user.updated", env.Action)
	assert.Equal(t, "u1", env.Data.UserID)
	assert.Equal(t, 3, env.Data.Count)
	assert.Equal(t, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC), env.Timestamp)
	assert.Equal(t, "profile", env.Metadata.Service)
	assert.Equal(t, "v2", env.Metadata.Version)
}

func TestDecodeEnvelopeMissingVersionMetadataOptional(t *testing.T) {
	raw := []byte(`{"id":"x","action":"a","data":{"userId":"u"},"metadata":{"service":"svc"}}`)
	env, err := DecodeEnvelope[samplePayload](raw)
	require.NoError(t, err)
	assert.Equal(t, "svc", env.Metadata.Service)
	assert.Equal(t, "", env.Metadata.Version)
}

func TestDecodeEnvelopeInvalidJSON(t *testing.T) {
	raw := []byte(`{not valid json`)
	env, err := DecodeEnvelope[samplePayload](raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "messaging: decode envelope:")
	// On error the zero envelope is returned.
	assert.Equal(t, "", env.ID)
}

func TestDecodeEnvelopeTypeMismatch(t *testing.T) {
	// data.count is a string but the payload expects an int.
	raw := []byte(`{"id":"x","action":"a","data":{"userId":"u","count":"nope"}}`)
	_, err := DecodeEnvelope[samplePayload](raw)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "messaging: decode envelope:")
}

func TestDecodeEnvelopeEmptyObject(t *testing.T) {
	env, err := DecodeEnvelope[samplePayload]([]byte(`{}`))
	require.NoError(t, err)
	assert.Equal(t, "", env.ID)
	assert.Equal(t, samplePayload{}, env.Data)
	assert.True(t, env.Timestamp.IsZero())
}

func TestDecodeEnvelopeWithMapData(t *testing.T) {
	raw := []byte(`{"id":"x","action":"a","data":{"anything":"goes"}}`)
	env, err := DecodeEnvelope[map[string]any](raw)
	require.NoError(t, err)
	assert.Equal(t, "goes", env.Data["anything"])
}
