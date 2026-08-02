package pinchatsyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/pinchatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/pinchat"
)

func item() pinchat.PinChatSyncDeviceCiphertext {
	return pinchat.PinChatSyncDeviceCiphertext{DeviceID: "device-1", Ciphertext: "cipher-1"}
}

func payload(n int) pinchat.PinChatSyncPayload {
	out := make(pinchat.PinChatSyncPayload, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := pinchatsyncvalidator.NewService()

	cases := []struct {
		name    string
		payload pinchat.PinChatSyncPayload
	}{
		{"single_item_min_boundary", payload(pinchat.MinPinChatSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(pinchat.MaxPinChatSyncCiphertextsPerEvent)},
		{"unicode_fields", pinchat.PinChatSyncPayload{{DeviceID: "دستگاه-Ω", Ciphertext: "🔐🔒"}}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyOrNilPayload_ReturnError(t *testing.T) {
	svc := pinchatsyncvalidator.NewService()

	for _, tc := range []struct {
		name string
		p    pinchat.PinChatSyncPayload
	}{
		{"nil", nil},
		{"empty", pinchat.PinChatSyncPayload{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.p)
			require.Error(t, err)
			assert.ErrorContains(t, err, "payload: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := pinchatsyncvalidator.NewService()

	cases := []struct {
		name     string
		payload  pinchat.PinChatSyncPayload
		contains []string
	}{
		{"over_max_items", payload(pinchat.MaxPinChatSyncCiphertextsPerEvent + 1), []string{"payload: count exceeds maximum of 6"}},
		{"missing_device_id", pinchat.PinChatSyncPayload{{Ciphertext: "c"}}, []string{"[0].deviceId: required"}},
		{"missing_ciphertext", pinchat.PinChatSyncPayload{{DeviceID: "d"}}, []string{"[0].ciphertext: required"}},
		{"both_missing", pinchat.PinChatSyncPayload{{}}, []string{"[0].deviceId: required", "[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() pinchat.PinChatSyncPayload {
				p := payload(pinchat.MaxPinChatSyncCiphertextsPerEvent + 1)
				p[2] = pinchat.PinChatSyncDeviceCiphertext{}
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
