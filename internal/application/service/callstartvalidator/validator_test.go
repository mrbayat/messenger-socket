package callstartvalidator_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/callstartvalidator"
	"socket-gateway-service/internal/domain/call"
)

func validEnvelope() call.CallStartEnvelope {
	return call.CallStartEnvelope{ReceiverDeviceID: "receiver-device-1", Ciphertext: "YWJj"}
}

func envelopes(n int) []call.CallStartEnvelope {
	out := make([]call.CallStartEnvelope, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, validEnvelope())
	}
	return out
}

func validPayload() call.StartCallPayload {
	return call.StartCallPayload{
		CalleeID:  "callee-1",
		CallType:  call.CallTypeVoice,
		ChatType:  call.ChatTypeDirect,
		Envelopes: []call.CallStartEnvelope{validEnvelope()},
	}
}

func TestUnit_ValidPayloads_ReturnNil(t *testing.T) {
	svc := callstartvalidator.NewService()

	// Valid base64 string longer than the ciphertext cap would only
	// trip the length rule, so keep valid ciphertexts within bounds.
	maxLenDeviceID := strings.Repeat("d", call.MaxCallStartReceiverDeviceIDLen)

	cases := []struct {
		name    string
		payload call.StartCallPayload
	}{
		{"baseline_voice_direct", validPayload()},
		{
			name: "video_group_enum_combo",
			payload: func() call.StartCallPayload {
				p := validPayload()
				p.CallType = call.CallTypeVideo
				p.ChatType = call.ChatTypeGroup
				return p
			}(),
		},
		{
			name: "max_envelopes_boundary",
			payload: func() call.StartCallPayload {
				p := validPayload()
				p.Envelopes = envelopes(call.MaxEnvelopesPerCallStart)
				return p
			}(),
		},
		{
			name: "device_id_at_max_length",
			payload: func() call.StartCallPayload {
				p := validPayload()
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: maxLenDeviceID, Ciphertext: "YWJj"}}
				return p
			}(),
		},
		{
			name: "ciphertext_at_max_length_still_valid_base64",
			payload: func() call.StartCallPayload {
				// 453 bytes -> 604 base64 chars, above the 600 cap would fail;
				// choose a size that encodes to exactly the cap.
				raw := make([]byte, (call.MaxCallStartCiphertextLen/4)*3)
				ct := base64.StdEncoding.EncodeToString(raw)
				p := validPayload()
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "d", Ciphertext: ct}}
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, svc.Validate(tc.payload))
		})
	}
}

func TestUnit_InvalidTopLevelFields_ReturnError(t *testing.T) {
	svc := callstartvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.StartCallPayload)
		contains []string
	}{
		{"empty_callee_id", func(p *call.StartCallPayload) { p.CalleeID = "" }, []string{"calleeId: required"}},
		{"empty_call_type", func(p *call.StartCallPayload) { p.CallType = "" }, []string{"callType: required"}},
		{"invalid_call_type_enum", func(p *call.StartCallPayload) { p.CallType = "TELEPATHY" }, []string{"callType: invalid-enum"}},
		{"empty_chat_type", func(p *call.StartCallPayload) { p.ChatType = "" }, []string{"chatType: required"}},
		{"invalid_chat_type_enum", func(p *call.StartCallPayload) { p.ChatType = "BROADCAST" }, []string{"chatType: invalid-enum"}},
		{
			name: "all_top_level_invalid",
			mutate: func(p *call.StartCallPayload) {
				p.CalleeID = ""
				p.CallType = "x"
				p.ChatType = "y"
				p.Envelopes = nil
			},
			contains: []string{"calleeId: required", "callType: invalid-enum", "chatType: invalid-enum", "envelopes: required and must be non-empty"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestUnit_InvalidEnvelopes_ReturnError(t *testing.T) {
	svc := callstartvalidator.NewService()

	cases := []struct {
		name     string
		mutate   func(*call.StartCallPayload)
		contains []string
	}{
		{"nil_envelopes", func(p *call.StartCallPayload) { p.Envelopes = nil }, []string{"envelopes: required and must be non-empty"}},
		{"empty_envelopes", func(p *call.StartCallPayload) { p.Envelopes = []call.CallStartEnvelope{} }, []string{"envelopes: required and must be non-empty"}},
		{
			name:     "over_max_envelopes",
			mutate:   func(p *call.StartCallPayload) { p.Envelopes = envelopes(call.MaxEnvelopesPerCallStart + 1) },
			contains: []string{"envelopes: count exceeds maximum of 3"},
		},
		{
			name: "missing_receiver_device_id",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{Ciphertext: "YWJj"}}
			},
			contains: []string{"envelopes[0].receiverDeviceID: required"},
		},
		{
			name: "receiver_device_id_over_max_length",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{
					ReceiverDeviceID: strings.Repeat("d", call.MaxCallStartReceiverDeviceIDLen+1),
					Ciphertext:       "YWJj",
				}}
			},
			contains: []string{"envelopes[0].receiverDeviceID: exceeds maximum length of 200"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "d"}}
			},
			contains: []string{"envelopes[0].ciphertext: required"},
		},
		{
			name: "ciphertext_invalid_base64",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "d", Ciphertext: "@@@not-base64@@@"}}
			},
			contains: []string{"envelopes[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_over_max_length",
			mutate: func(p *call.StartCallPayload) {
				// Valid base64 longer than the cap: only the length rule trips.
				raw := make([]byte, call.MaxCallStartCiphertextLen) // encodes to > cap chars
				ct := base64.StdEncoding.EncodeToString(raw)
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "d", Ciphertext: ct}}
			},
			contains: []string{"envelopes[0].ciphertext: exceeds maximum length of 600"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *call.StartCallPayload) {
				env := envelopes(call.MaxEnvelopesPerCallStart + 1)
				env[1] = call.CallStartEnvelope{}
				p.Envelopes = env
			},
			contains: []string{"envelopes: count exceeds maximum of 3", "envelopes[1].receiverDeviceID: required", "envelopes[1].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayload()
			tc.mutate(&p)
			err := svc.Validate(p)
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
