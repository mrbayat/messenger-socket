package groupreceiptstatus_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/groupreceiptstatus"
	"socket-gateway-service/internal/domain/messaging"
)

type stubFanOut struct {
	calls []fanOutCall
	err   error
}

type fanOutCall struct {
	data      messaging.ReceiptStatusData
	timestamp time.Time
}

func (s *stubFanOut) FanOut(_ context.Context, data messaging.ReceiptStatusData, timestamp time.Time) error {
	s.calls = append(s.calls, fanOutCall{data: data, timestamp: timestamp})
	return s.err
}

func receiptEnvelope(action string, status uint8) []byte {
	raw, err := json.Marshal(map[string]any{
		"action": action,
		"data": map[string]any{
			"groupId":                "018f0000-0000-7000-8000-000000000001",
			"messageId":              "018f0000-0000-7000-8000-0000000000aa",
			"senderUserId":           "018f0000-0000-7000-8000-000000000099",
			"status":                 status,
			"expectedRecipientCount": 2,
		},
		"timestamp": time.Date(2026, 11, 14, 10, 15, 30, 123000000, time.UTC).Format(time.RFC3339Nano),
	})
	if err != nil {
		panic(err)
	}
	return raw
}

func TestHandler_Topic(t *testing.T) {
	assert.Equal(t, messaging.TopicGroupMessaging, groupreceiptstatus.NewHandler(&stubFanOut{}).Topic())
}

func TestHandler_Delivered_DelegatesToFanOut(t *testing.T) {
	f := &stubFanOut{}
	h := groupreceiptstatus.NewHandler(f)

	require.NoError(t, h.Handle(context.Background(), receiptEnvelope(
		messaging.ActionGroupMessageReceiptStatus,
		messaging.ReceiptStatusDelivered,
	)))

	require.Len(t, f.calls, 1)
	assert.Equal(t, messaging.ReceiptStatusData{
		GroupID:                "018f0000-0000-7000-8000-000000000001",
		MessageID:              "018f0000-0000-7000-8000-0000000000aa",
		SenderUserID:           "018f0000-0000-7000-8000-000000000099",
		Status:                 messaging.ReceiptStatusDelivered,
		ExpectedRecipientCount: 2,
	}, f.calls[0].data)
	assert.True(t, f.calls[0].timestamp.Equal(time.Date(2026, 11, 14, 10, 15, 30, 123000000, time.UTC)))
}

func TestHandler_Read_DelegatesToFanOut(t *testing.T) {
	f := &stubFanOut{}
	h := groupreceiptstatus.NewHandler(f)

	require.NoError(t, h.Handle(context.Background(), receiptEnvelope(
		messaging.ActionGroupMessageReceiptStatus,
		messaging.ReceiptStatusRead,
	)))

	require.Len(t, f.calls, 1)
	assert.Equal(t, messaging.ReceiptStatusRead, f.calls[0].data.Status)
}

func TestHandler_FanOutError_Propagates(t *testing.T) {
	h := groupreceiptstatus.NewHandler(&stubFanOut{err: errors.New("store down")})
	require.Error(t, h.Handle(context.Background(), receiptEnvelope(
		messaging.ActionGroupMessageReceiptStatus,
		messaging.ReceiptStatusDelivered,
	)))
}

func TestHandler_DuplicateTicks_Safe(t *testing.T) {
	f := &stubFanOut{}
	h := groupreceiptstatus.NewHandler(f)
	raw := receiptEnvelope(messaging.ActionGroupMessageReceiptStatus, messaging.ReceiptStatusDelivered)
	require.NoError(t, h.Handle(context.Background(), raw))
	require.NoError(t, h.Handle(context.Background(), raw))
	assert.Len(t, f.calls, 2)
}

func TestHandler_Poison_AcksWithoutFanOut(t *testing.T) {
	f := &stubFanOut{}
	h := groupreceiptstatus.NewHandler(f)
	cases := []struct {
		name string
		raw  []byte
	}{
		{"unknown_action", receiptEnvelope("group.message.something_else", messaging.ReceiptStatusDelivered)},
		{"status_sent", receiptEnvelope(messaging.ActionGroupMessageReceiptStatus, 0)},
		{"status_unknown", receiptEnvelope(messaging.ActionGroupMessageReceiptStatus, 9)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, h.Handle(context.Background(), tc.raw))
		})
	}
	assert.Empty(t, f.calls)
}

func TestHandler_MissingSender_Errors(t *testing.T) {
	f := &stubFanOut{}
	h := groupreceiptstatus.NewHandler(f)
	raw, err := json.Marshal(map[string]any{
		"action": messaging.ActionGroupMessageReceiptStatus,
		"data": map[string]any{
			"groupId":                "g1",
			"messageId":              "m1",
			"senderUserId":           "",
			"status":                 messaging.ReceiptStatusDelivered,
			"expectedRecipientCount": 1,
		},
		"timestamp": "2026-11-14T10:15:30.123Z",
	})
	require.NoError(t, err)
	require.Error(t, h.Handle(context.Background(), raw))
	assert.Empty(t, f.calls)
}

func TestHandler_BadJSON_ReturnsError(t *testing.T) {
	f := &stubFanOut{}
	err := groupreceiptstatus.NewHandler(f).Handle(context.Background(), []byte(`{not-json`))
	require.Error(t, err)
	assert.Empty(t, f.calls)
}
