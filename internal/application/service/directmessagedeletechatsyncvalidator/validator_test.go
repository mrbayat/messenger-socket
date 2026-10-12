package directmessagedeletechatsyncvalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeletechatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const (
	validDeviceID = "018f1234-5678-7890-abcd-ef1234567890"
	validChatID   = "chat-0123456789abcdef"
)

func item() directmessage.DirectMessageDeleteChatSyncDeviceCiphertext {
	return directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "YWJj"}
}

func messages(n int) []directmessage.DirectMessageDeleteChatSyncDeviceCiphertext {
	out := make([]directmessage.DirectMessageDeleteChatSyncDeviceCiphertext, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func payload(msgs ...directmessage.DirectMessageDeleteChatSyncDeviceCiphertext) directmessage.DirectMessageDeleteChatSyncPayload {
	return directmessage.DirectMessageDeleteChatSyncPayload{ChatID: validChatID, Messages: msgs}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteChatSyncPayload
	}{
		{"nil_messages", directmessage.DirectMessageDeleteChatSyncPayload{ChatID: validChatID}},
		{"empty_min_boundary", payload(messages(directmessage.MinDeleteChatSyncCiphertextsPerEvent)...)},
		{"single_item", payload(item())},
		{"max_items_boundary", payload(messages(directmessage.MaxDeleteChatSyncCiphertextsPerEvent)...)},
		{"ciphertext_at_max_length", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: maxCiphertext})},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageDeleteChatSyncPayload
		contains []string
	}{
		{"missing_chat_id", directmessage.DirectMessageDeleteChatSyncPayload{Messages: messages(1)}, []string{"chatId:"}},
		{"missing_chat_id_empty_messages", directmessage.DirectMessageDeleteChatSyncPayload{}, []string{"chatId:"}},
		{"short_chat_id", directmessage.DirectMessageDeleteChatSyncPayload{ChatID: "c1"}, []string{"chatId: below minimum length"}},
		{"over_max_items", payload(messages(directmessage.MaxDeleteChatSyncCiphertextsPerEvent + 1)...), []string{"messages: count exceeds maximum of 2"}},
		{"missing_device_id", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{Ciphertext: "YWJj"}), []string{"messages[0].deviceId: required"}},
		{"invalid_device_id", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: "not-uuid", Ciphertext: "YWJj"}), []string{"messages[0].deviceId: must be a valid uuidv7"}},
		{"missing_ciphertext", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: validDeviceID}), []string{"messages[0].ciphertext: required"}},
		{"invalid_ciphertext_base64", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}), []string{"messages[0].ciphertext: invalid-base64"}},
		{"ciphertext_over_max_length", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}), []string{"messages[0].ciphertext: exceeds maximum length of 65536"}},
		{"both_missing", payload(directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{}), []string{"messages[0].deviceId: required", "messages[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() directmessage.DirectMessageDeleteChatSyncPayload {
				p := payload(messages(directmessage.MaxDeleteChatSyncCiphertextsPerEvent + 1)...)
				p.Messages[1] = directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{}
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
