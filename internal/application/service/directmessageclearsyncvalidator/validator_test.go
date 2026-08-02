package directmessageclearsyncvalidator_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/directmessageclearsyncvalidator"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

func item() directmessage.DirectMessageClearSyncDeviceCiphertext {
	return directmessage.DirectMessageClearSyncDeviceCiphertext{DeviceID: "device-1", Ciphertext: "cipher-1"}
}

func payload(n int) directmessage.DirectMessageClearSyncPayload {
	out := make(directmessage.DirectMessageClearSyncPayload, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, item())
	}
	return out
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := directmessageclearsyncvalidator.NewService()

	cases := []struct {
		name    string
		payload directmessage.DirectMessageClearSyncPayload
	}{
		{"single_item_min_boundary", payload(directmessage.MinClearSyncCiphertextsPerEvent)},
		{"max_items_boundary", payload(directmessage.MaxClearSyncCiphertextsPerEvent)},
		{
			name: "unicode_fields",
			payload: directmessage.DirectMessageClearSyncPayload{
				{DeviceID: "دستگاه-Ω", Ciphertext: "🔐🔒"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_EmptyOrNilPayload_ReturnError(t *testing.T) {
	svc := directmessageclearsyncvalidator.NewService()

	for _, tc := range []struct {
		name string
		p    directmessage.DirectMessageClearSyncPayload
	}{
		{"nil", nil},
		{"empty", directmessage.DirectMessageClearSyncPayload{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := svc.Validate(tc.p)
			require.Error(t, err)
			assert.ErrorContains(t, err, "payload: required and must be a non-empty array")
		})
	}
}

func TestUnit_InvalidPayloads_ReturnError(t *testing.T) {
	svc := directmessageclearsyncvalidator.NewService()

	cases := []struct {
		name     string
		payload  directmessage.DirectMessageClearSyncPayload
		contains []string
	}{
		{
			name:     "over_max_items",
			payload:  payload(directmessage.MaxClearSyncCiphertextsPerEvent + 1),
			contains: []string{"payload: count exceeds maximum of 6"},
		},
		{
			name:     "missing_device_id",
			payload:  directmessage.DirectMessageClearSyncPayload{{Ciphertext: "c"}},
			contains: []string{"[0].deviceId: required"},
		},
		{
			name:     "missing_ciphertext",
			payload:  directmessage.DirectMessageClearSyncPayload{{DeviceID: "d"}},
			contains: []string{"[0].ciphertext: required"},
		},
		{
			name:     "both_missing",
			payload:  directmessage.DirectMessageClearSyncPayload{{}},
			contains: []string{"[0].deviceId: required", "[0].ciphertext: required"},
		},
		{
			name: "over_cap_and_structural_together",
			payload: func() directmessage.DirectMessageClearSyncPayload {
				p := payload(directmessage.MaxClearSyncCiphertextsPerEvent + 1)
				p[2] = directmessage.DirectMessageClearSyncDeviceCiphertext{}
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
