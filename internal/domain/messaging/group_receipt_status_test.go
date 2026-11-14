package messaging_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/messaging"
)

const (
	fixtureGroupID  = "018f0000-0000-7000-8000-000000000001"
	fixtureMsgID    = "018f0000-0000-7000-8000-0000000000aa"
	fixtureSenderID = "018f0000-0000-7000-8000-000000000099"
)

func TestDecodeReceiptStatusEnvelope_DeliveredFixture(t *testing.T) {
	raw := []byte(`{
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "senderUserId": "018f0000-0000-7000-8000-000000000099",
    "status": 1,
    "expectedRecipientCount": 2
  },
  "timestamp": "2026-11-14T10:15:30.123Z"
}`)

	env, err := messaging.DecodeReceiptStatusEnvelope(raw)
	require.NoError(t, err)
	assert.Equal(t, messaging.ActionGroupMessageReceiptStatus, env.Action)
	assert.Equal(t, fixtureGroupID, env.Data.GroupID)
	assert.Equal(t, fixtureMsgID, env.Data.MessageID)
	assert.Equal(t, fixtureSenderID, env.Data.SenderUserID)
	assert.Equal(t, messaging.ReceiptStatusDelivered, env.Data.Status)
	assert.Equal(t, 2, env.Data.ExpectedRecipientCount)
	assert.True(t, env.Timestamp.Equal(time.Date(2026, 11, 14, 10, 15, 30, 123000000, time.UTC)))
}

func TestDecodeReceiptStatusEnvelope_ReadFixture(t *testing.T) {
	raw := []byte(`{
  "action": "group.message.receipt_status",
  "data": {
    "groupId": "018f0000-0000-7000-8000-000000000001",
    "messageId": "018f0000-0000-7000-8000-0000000000aa",
    "senderUserId": "018f0000-0000-7000-8000-000000000099",
    "status": 2,
    "expectedRecipientCount": 2
  },
  "timestamp": "2026-11-14T10:16:01.456Z"
}`)

	env, err := messaging.DecodeReceiptStatusEnvelope(raw)
	require.NoError(t, err)
	assert.Equal(t, messaging.ReceiptStatusRead, env.Data.Status)
	assert.True(t, env.Timestamp.Equal(time.Date(2026, 11, 14, 10, 16, 1, 456000000, time.UTC)))
}

func TestDecodeReceiptStatusEnvelope_BadJSON(t *testing.T) {
	_, err := messaging.DecodeReceiptStatusEnvelope([]byte(`{not-json`))
	require.Error(t, err)
}

func TestIsKnownReceiptStatus(t *testing.T) {
	assert.True(t, messaging.IsKnownReceiptStatus(messaging.ReceiptStatusDelivered))
	assert.True(t, messaging.IsKnownReceiptStatus(messaging.ReceiptStatusRead))
	assert.False(t, messaging.IsKnownReceiptStatus(0))
	assert.False(t, messaging.IsKnownReceiptStatus(3))
}
