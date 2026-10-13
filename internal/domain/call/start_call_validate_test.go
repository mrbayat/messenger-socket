package call_test

import (
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/call"
	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
)

// Canonical UUIDv7s (version nibble 7, RFC 4122 variant).
const (
	validCalleeIDStartCall  = "018f1234-5678-7890-abcd-ef1234567890"
	validDeviceIDStartCall  = "018f1234-5678-7890-abcd-ef1234567891"
	validDeviceID2StartCall = "018f1234-5678-7890-abcd-ef1234567892"
	validDeviceID3StartCall = "018f1234-5678-7890-abcd-ef1234567893"
)

func validEnvelopeStartCall() call.CallStartEnvelope {
	return call.CallStartEnvelope{ReceiverDeviceID: validDeviceIDStartCall, Ciphertext: "YWJj"}
}

func envelopesStartCall(n int) []call.CallStartEnvelope {
	ids := []string{validDeviceIDStartCall, validDeviceID2StartCall, validDeviceID3StartCall, "018f1234-5678-7890-abcd-ef1234567894"}
	out := make([]call.CallStartEnvelope, 0, n)
	for i := 0; i < n; i++ {
		id := ids[i%len(ids)]
		out = append(out, call.CallStartEnvelope{ReceiverDeviceID: id, Ciphertext: "YWJj"})
	}
	return out
}

func validPayloadStartCall() call.StartCallPayload {
	return call.StartCallPayload{
		CalleeID:  validCalleeIDStartCall,
		CallType:  call.CallTypeVoice,
		ChatType:  call.ChatTypeDirect,
		Envelopes: []call.CallStartEnvelope{validEnvelopeStartCall()},
	}
}

// Only the canonical lowercase form matches stored user keys.
func TestStartCall_Unit_UppercaseCalleeID_Rejected(t *testing.T) {
	p := validPayloadStartCall()
	p.CalleeID = "018F1234-5678-7890-ABCD-EF1234567890"
	err := p.Validate()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "calleeId")
}

func TestStartCall_Unit_ValidPayloads_ReturnNil(t *testing.T) {

	cases := []struct {
		name    string
		payload call.StartCallPayload
	}{
		{"baseline_voice_direct", validPayloadStartCall()},
		{
			name: "video_group_enum_combo",
			payload: func() call.StartCallPayload {
				p := validPayloadStartCall()
				p.CallType = call.CallTypeVideo
				p.ChatType = call.ChatTypeGroup
				return p
			}(),
		},
		{
			name: "max_envelopes_boundary",
			payload: func() call.StartCallPayload {
				p := validPayloadStartCall()
				p.Envelopes = envelopesStartCall(call.MaxEnvelopesPerCallStart)
				return p
			}(),
		},
		{
			name: "padded_whitespace_callee_id",
			payload: func() call.StartCallPayload {
				p := validPayloadStartCall()
				p.CalleeID = "  " + validCalleeIDStartCall + "  "
				return p
			}(),
		},
		{
			name: "ciphertext_at_max_length_still_valid_base64",
			payload: func() call.StartCallPayload {
				raw := make([]byte, (domainciphertext.MaxLen/4)*3)
				ct := base64.StdEncoding.EncodeToString(raw)
				p := validPayloadStartCall()
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: validDeviceIDStartCall, Ciphertext: ct}}
				return p
			}(),
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.NoError(t, tc.payload.Validate())
		})
	}
}

func TestStartCall_Unit_InvalidTopLevelFields_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		mutate   func(*call.StartCallPayload)
		contains []string
	}{
		{"empty_callee_id", func(p *call.StartCallPayload) { p.CalleeID = "" }, []string{"calleeId: required"}},
		{"whitespace_only_callee_id", func(p *call.StartCallPayload) { p.CalleeID = "   " }, []string{"calleeId: required"}},
		{"invalid_callee_id", func(p *call.StartCallPayload) { p.CalleeID = "callee-1" }, []string{"calleeId: must be a valid uuidv7"}},
		{"uuid_v4_callee_id", func(p *call.StartCallPayload) {
			p.CalleeID = "550e8400-e29b-41d4-a716-446655440000"
		}, []string{"calleeId: must be a valid uuidv7"}},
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
			p := validPayloadStartCall()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestStartCall_Unit_InvalidEnvelopes_ReturnError(t *testing.T) {

	cases := []struct {
		name     string
		mutate   func(*call.StartCallPayload)
		contains []string
	}{
		{"nil_envelopes", func(p *call.StartCallPayload) { p.Envelopes = nil }, []string{"envelopes: required and must be non-empty"}},
		{"empty_envelopes", func(p *call.StartCallPayload) { p.Envelopes = []call.CallStartEnvelope{} }, []string{"envelopes: required and must be non-empty"}},
		{
			name:     "over_max_envelopes",
			mutate:   func(p *call.StartCallPayload) { p.Envelopes = envelopesStartCall(call.MaxEnvelopesPerCallStart + 1) },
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
			name: "whitespace_only_receiver_device_id",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "   ", Ciphertext: "YWJj"}}
			},
			contains: []string{"envelopes[0].receiverDeviceID: required"},
		},
		{
			name: "invalid_receiver_device_id",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: "device-1", Ciphertext: "YWJj"}}
			},
			contains: []string{"envelopes[0].receiverDeviceID: must be a valid uuidv7"},
		},
		{
			name: "missing_ciphertext",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: validDeviceIDStartCall}}
			},
			contains: []string{"envelopes[0].ciphertext: required"},
		},
		{
			name: "whitespace_only_ciphertext",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: validDeviceIDStartCall, Ciphertext: "   "}}
			},
			contains: []string{"envelopes[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_invalid_base64",
			mutate: func(p *call.StartCallPayload) {
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: validDeviceIDStartCall, Ciphertext: "@@@not-base64@@@"}}
			},
			contains: []string{"envelopes[0].ciphertext: invalid-base64"},
		},
		{
			name: "ciphertext_over_max_length",
			mutate: func(p *call.StartCallPayload) {
				ct := base64.StdEncoding.EncodeToString([]byte(strings.Repeat("x", domainciphertext.MaxLen)))
				p.Envelopes = []call.CallStartEnvelope{{ReceiverDeviceID: validDeviceIDStartCall, Ciphertext: ct}}
			},
			contains: []string{"envelopes[0].ciphertext: exceeds maximum length of 65536"},
		},
		{
			name: "over_cap_and_structural_together",
			mutate: func(p *call.StartCallPayload) {
				env := envelopesStartCall(call.MaxEnvelopesPerCallStart + 1)
				env[1] = call.CallStartEnvelope{}
				p.Envelopes = env
			},
			contains: []string{"envelopes: count exceeds maximum of 3", "envelopes[1].receiverDeviceID: required", "envelopes[1].ciphertext: required"},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := validPayloadStartCall()
			tc.mutate(&p)
			err := p.Validate()
			require.Error(t, err)
			for _, want := range tc.contains {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}
