package archivechatsyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/archivechatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/archivechat"
)

func item() archivechat.ArchiveChatSyncDeviceCiphertext {
	return archivechat.ArchiveChatSyncDeviceCiphertext{DeviceID: "device-1", Ciphertext: "cipher-1"}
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

	cases := []struct {
		name    string
		payload archivechat.ArchiveChatSyncPayload
	}{
		{"single_item_min_boundary", payload(archivechat.MinArchiveChatSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent)},
		{"unicode_fields", archivechat.ArchiveChatSyncPayload{{DeviceID: "دستگاه-Ω", Ciphertext: "🔐🔒"}}},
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

	cases := []struct {
		name     string
		payload  archivechat.ArchiveChatSyncPayload
		contains []string
	}{
		{"over_max_items", payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent + 1), []string{"payload: count exceeds maximum of 6"}},
		{"missing_device_id", archivechat.ArchiveChatSyncPayload{{Ciphertext: "c"}}, []string{"[0].deviceId: required"}},
		{"missing_ciphertext", archivechat.ArchiveChatSyncPayload{{DeviceID: "d"}}, []string{"[0].ciphertext: required"}},
		{"both_missing", archivechat.ArchiveChatSyncPayload{{}}, []string{"[0].deviceId: required", "[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() archivechat.ArchiveChatSyncPayload {
				p := payload(archivechat.MaxArchiveChatSyncCiphertextsPerEvent + 1)
				p[2] = archivechat.ArchiveChatSyncDeviceCiphertext{}
				return p
			}(),
			contains: []string{"payload: count exceeds maximum of 6", "[2].deviceId: required", "[2].ciphertext: required"},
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
