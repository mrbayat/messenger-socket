package directmessagedeletechatsyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessagedeletechatsyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func item() directmessage.DirectMessageDeleteChatSyncDeviceCiphertext {
	return directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{DeviceID: "device-1", Ciphertext: "cipher-1"}
}

func payload(n int) directmessage.DirectMessageDeleteChatSyncPayload {
	out := make(directmessage.DirectMessageDeleteChatSyncPayload, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.DirectMessageDeleteChatSyncPayload
	}{
		{"single_item_min_boundary", payload(directmessage.MinDeleteChatSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(directmessage.MaxDeleteChatSyncCiphertextsPerEvent)},
		{
			name:    "unicode_fields",
			payload: directmessage.DirectMessageDeleteChatSyncPayload{{DeviceID: "دستگاه-Ω", Ciphertext: "🔐🔒"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyOrNilPayload_ReturnError(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	for _, tc := range []struct {
		name string
		p    directmessage.DirectMessageDeleteChatSyncPayload
	}{
		{"nil", nil},
		{"empty", directmessage.DirectMessageDeleteChatSyncPayload{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.p)
			require.Error(t, err)
			assert.ErrorContains(t, err, "payload: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessagedeletechatsyncvalidator.NewService()

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageDeleteChatSyncPayload
		contains []string
	}{
		{"over_max_items", payload(directmessage.MaxDeleteChatSyncCiphertextsPerEvent + 1), []string{"payload: count exceeds maximum of 6"}},
		{"missing_device_id", directmessage.DirectMessageDeleteChatSyncPayload{{Ciphertext: "c"}}, []string{"[0].deviceId: required"}},
		{"missing_ciphertext", directmessage.DirectMessageDeleteChatSyncPayload{{DeviceID: "d"}}, []string{"[0].ciphertext: required"}},
		{"both_missing", directmessage.DirectMessageDeleteChatSyncPayload{{}}, []string{"[0].deviceId: required", "[0].ciphertext: required"}},
		{
			name: "over_cap_and_structural_together",
			payload: func() directmessage.DirectMessageDeleteChatSyncPayload {
				p := payload(directmessage.MaxDeleteChatSyncCiphertextsPerEvent + 1)
				p[1] = directmessage.DirectMessageDeleteChatSyncDeviceCiphertext{}
				return p
			}(),
			contains: []string{"payload: count exceeds maximum of 6", "[1].deviceId: required", "[1].ciphertext: required"},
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
