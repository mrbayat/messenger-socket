package directmessageclearsyncvalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessageclearsyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const (
	validDeviceID = "018f1234-5678-7890-abcd-ef1234567890"
	validChatID   = "chat-0123456789abcdef"
)

func item() directmessage.DirectMessageClearSyncDeviceCiphertext {
	return directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "YWJj"}
}

func messages(n int) []directmessage.DirectMessageClearSyncDeviceCiphertext {
	out := make([]directmessage.DirectMessageClearSyncDeviceCiphertext, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func payload(msgs ...directmessage.DirectMessageClearSyncDeviceCiphertext) directmessage.DirectMessageClearSyncPayload {
	return directmessage.DirectMessageClearSyncPayload{ChatID: validChatID, Messages: msgs}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessageclearsyncvalidator.NewService()

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload directmessage.DirectMessageClearSyncPayload
	}{
		{"nil_messages", directmessage.DirectMessageClearSyncPayload{ChatID: validChatID}},
		{"empty_min_boundary", payload(messages(directmessage.MinClearSyncCiphertextsPerEvent)...)},
		{"single_item", payload(item())},
		{"max_items_boundary", payload(messages(directmessage.MaxClearSyncCiphertextsPerEvent)...)},
		{"ciphertext_at_max_length", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: maxCiphertext})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessageclearsyncvalidator.NewService()

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageClearSyncPayload
		contains []string
	}{
		{"missing_chat_id", directmessage.DirectMessageClearSyncPayload{Messages: messages(1)}, []string{"chatId:"}},
		{"missing_chat_id_empty_messages", directmessage.DirectMessageClearSyncPayload{}, []string{"chatId:"}},
		{"short_chat_id", directmessage.DirectMessageClearSyncPayload{ChatID: "c1"}, []string{"chatId: below minimum length"}},
		{"over_max_items", payload(messages(directmessage.MaxClearSyncCiphertextsPerEvent + 1)...), []string{"messages: count exceeds maximum of 2"}},
		{"missing_device_id", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{Ciphertext: "YWJj"}), []string{"messages[0].deviceId: required"}},
		{"invalid_device_id", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: "not-uuid", Ciphertext: "YWJj"}), []string{"messages[0].deviceId: must be a valid uuidv7"}},
		{"missing_ciphertext", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: validDeviceID}), []string{"messages[0].ciphertext: required"}},
		{"invalid_ciphertext_base64", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}), []string{"messages[0].ciphertext: invalid-base64"}},
		{"ciphertext_over_max_length", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}), []string{"messages[0].ciphertext: exceeds maximum length of 65536"}},
		{"both_missing", payload(directmessage.DirectMessageClearSyncDeviceCiphertext{}), []string{"messages[0].deviceId: required", "messages[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() directmessage.DirectMessageClearSyncPayload {
				p := payload(messages(directmessage.MaxClearSyncCiphertextsPerEvent + 1)...)
				p.Messages[1] = directmessage.DirectMessageClearSyncDeviceCiphertext{}
				return p
			}(),
			contains: []string{"messages: count exceeds maximum of 2", "messages[1].deviceId: required", "messages[1].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.payload)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
