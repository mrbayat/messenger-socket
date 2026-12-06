package messaging_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/messaging"
)

func TestDecodeEnvelope_ReceiptStatusDelivered(t *testing.T) {
	raw := []byte(`{
  "id": "evt-1",
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "g1",
    "messageId": "m1",
    "senderUserId": "u1",
    "status": 1,
    "expectedRecipientCount": 3
  },
  "timestamp": "2026-01-02T03:04:05Z",
  "metadata": {}
}`)
	env, err := messaging.DecodeEnvelope[messaging.ReceiptStatusData](raw)
	require.NoError(t, err)
	assert.Equal(t, "evt-1", env.ID)
	assert.Equal(t, messaging.ActionGroupMessageReceiptStatus, env.Action)
	assert.Equal(t, "g1", env.Data.GroupID)
	assert.Equal(t, "u1", env.Data.SenderUserID)
	assert.Equal(t, messaging.ReceiptStatusDelivered, env.Data.Status)
	assert.Equal(t, 3, env.Data.ExpectedRecipientCount)
	assert.True(t, env.Timestamp.Equal(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)))
}

func TestDecodeEnvelope_ReceiptStatusRead(t *testing.T) {
	raw := []byte(`{
  "id": "evt-2",
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "g1",
    "messageId": "m2",
    "senderUserId": "u1",
    "status": 2,
    "expectedRecipientCount": 3
  },
  "timestamp": "2026-01-02T03:04:05Z",
  "metadata": {}
}`)
	env, err := messaging.DecodeEnvelope[messaging.ReceiptStatusData](raw)
	require.NoError(t, err)
	assert.Equal(t, messaging.ReceiptStatusRead, env.Data.Status)
	assert.True(t, messaging.IsKnownReceiptStatus(env.Data.Status))
}

func TestIsKnownReceiptStatus(t *testing.T) {
	assert.False(t, messaging.IsKnownReceiptStatus(0))
	assert.True(t, messaging.IsKnownReceiptStatus(messaging.ReceiptStatusDelivered))
	assert.True(t, messaging.IsKnownReceiptStatus(messaging.ReceiptStatusRead))
	assert.False(t, messaging.IsKnownReceiptStatus(9))
}

func TestDecodeEnvelope_ReceiptStatusBadJSON(t *testing.T) {
	_, err := messaging.DecodeEnvelope[messaging.ReceiptStatusData]([]byte(`{not-json`))
	require.Error(t, err)
}

func TestReceiptStatusData_JSONRoundTrip(t *testing.T) {
	in := messaging.ReceiptStatusData{
		GroupID: "g", MessageID: "m", SenderUserID: "s",
		Status: 1, ExpectedRecipientCount: 2,
	}
	raw, err := json.Marshal(in)
	require.NoError(t, err)
	var out messaging.ReceiptStatusData
	require.NoError(t, json.Unmarshal(raw, &out))
	assert.Equal(t, in, out)
}
