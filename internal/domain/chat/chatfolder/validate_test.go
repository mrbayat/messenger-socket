package chatfolder_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat/chatfolder"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const validDeviceID = "018f1234-5678-7890-abcd-ef1234567890"

func item() chatfolder.ChatFolderSyncDeviceCiphertext {
	return chatfolder.ChatFolderSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "YWJj"}
}

func payload(n int) chatfolder.ChatFolderSyncPayload {
	out := make(chatfolder.ChatFolderSyncPayload, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload chatfolder.ChatFolderSyncPayload
	}{
		{"single_item_min_boundary", payload(chatfolder.MinChatFolderSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(chatfolder.MaxChatFolderSyncCiphertextsPerEvent)},
		{"ciphertext_at_max_length", chatfolder.ChatFolderSyncPayload{{DeviceID: validDeviceID, Ciphertext: maxCiphertext}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestUnit_EmptyOrNilPayload_ReturnError(t *testing.T) {

	for _, tc := range []struct {
		name string
		p    chatfolder.ChatFolderSyncPayload
	}{
		{"nil", nil},
		{"empty", chatfolder.ChatFolderSyncPayload{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.p.Validate()
			require.Error(t, err)
			assert.ErrorContains(t, err, "payload: required and must be non-empty")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		payload  chatfolder.ChatFolderSyncPayload
		contains []string
	}{
		{"over_max_items", payload(chatfolder.MaxChatFolderSyncCiphertextsPerEvent + 1), []string{"payload: count exceeds maximum of 2"}},
		{"missing_device_id", chatfolder.ChatFolderSyncPayload{{Ciphertext: "YWJj"}}, []string{"[0].deviceId: required"}},
		{"invalid_device_id", chatfolder.ChatFolderSyncPayload{{DeviceID: "not-uuid", Ciphertext: "YWJj"}}, []string{"[0].deviceId: must be a valid uuidv7"}},
		{"missing_ciphertext", chatfolder.ChatFolderSyncPayload{{DeviceID: validDeviceID}}, []string{"[0].ciphertext: required"}},
		{"invalid_ciphertext_base64", chatfolder.ChatFolderSyncPayload{{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}}, []string{"[0].ciphertext: invalid-base64"}},
		{"ciphertext_over_max_length", chatfolder.ChatFolderSyncPayload{{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}}, []string{"[0].ciphertext: exceeds maximum length of 65536"}},
		{"both_missing", chatfolder.ChatFolderSyncPayload{{}}, []string{"[0].deviceId: required", "[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() chatfolder.ChatFolderSyncPayload {
				p := payload(chatfolder.MaxChatFolderSyncCiphertextsPerEvent + 1)
				p[1] = chatfolder.ChatFolderSyncDeviceCiphertext{}
				return p
			}(),
			contains: []string{"payload: count exceeds maximum of 2", "[1].deviceId: required", "[1].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.payload.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
