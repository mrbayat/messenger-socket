package archivechatsyncvalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/archivechatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/archivechat"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

const validDeviceID = "018f1234-5678-7890-abcd-ef1234567890"

func item() archivechat.ArchiveChatSyncDeviceCiphertext {
	return archivechat.ArchiveChatSyncDeviceCiphertext{DeviceID: validDeviceID, Ciphertext: "YWJj"}
}

func payload(n int) archivechat.ArchiveChatSyncPayload {
	out := make(archivechat.ArchiveChatSyncPayload, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := archivechatsyncvalidator.NewService()

	raw := make([]byte, (domainciphertext.MaxLen/4)*3)
	maxCiphertext := base64.StdEncoding.EncodeToString(raw)
	require.LessOrEqual(t, len(maxCiphertext), domainciphertext.MaxLen)

	cases := []struct {
		name    string
		payload archivechat.ArchiveChatSyncPayload
	}{
		{"single_item_min_boundary", payload(archivechat.MinArchiveChatSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent)},
		{"ciphertext_at_max_length", archivechat.ArchiveChatSyncPayload{{DeviceID: validDeviceID, Ciphertext: maxCiphertext}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyOrNilPayload_ReturnError(t *testing.T) {
	svc := archivechatsyncvalidator.NewService()

	for _, tc := range []struct {
		name string
		p    archivechat.ArchiveChatSyncPayload
	}{
		{"nil", nil},
		{"empty", archivechat.ArchiveChatSyncPayload{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.p)
			require.Error(t, err)
			assert.ErrorContains(t, err, "payload: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := archivechatsyncvalidator.NewService()

	overMaxCiphertext := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))

	cases := []struct {
		name     string
		payload  archivechat.ArchiveChatSyncPayload
		contains []string
	}{
		{"over_max_items", payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent + 1), []string{"payload: count exceeds maximum of 2"}},
		{"missing_device_id", archivechat.ArchiveChatSyncPayload{{Ciphertext: "YWJj"}}, []string{"[0].deviceId: required"}},
		{"invalid_device_id", archivechat.ArchiveChatSyncPayload{{DeviceID: "not-uuid", Ciphertext: "YWJj"}}, []string{"[0].deviceId: must be a valid uuidv7"}},
		{"missing_ciphertext", archivechat.ArchiveChatSyncPayload{{DeviceID: validDeviceID}}, []string{"[0].ciphertext: required"}},
		{"invalid_ciphertext_base64", archivechat.ArchiveChatSyncPayload{{DeviceID: validDeviceID, Ciphertext: "@@@not-base64@@@"}}, []string{"[0].ciphertext: invalid-base64"}},
		{"ciphertext_over_max_length", archivechat.ArchiveChatSyncPayload{{DeviceID: validDeviceID, Ciphertext: overMaxCiphertext}}, []string{"[0].ciphertext: exceeds maximum length of 65536"}},
		{"both_missing", archivechat.ArchiveChatSyncPayload{{}}, []string{"[0].deviceId: required", "[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() archivechat.ArchiveChatSyncPayload {
				p := payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent + 1)
				p[1] = archivechat.ArchiveChatSyncDeviceCiphertext{}
				return p
			}(),
			contains: []string{"payload: count exceeds maximum of 2", "[1].deviceId: required", "[1].ciphertext: required"},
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
