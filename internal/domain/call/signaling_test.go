package call

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCallTypeIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   CallType
		want bool
	}{
		{name: "voice", in: CallTypeVoice, want: true},
		{name: "video", in: CallTypeVideo, want: true},
		{name: "empty", in: CallType(""), want: false},
		{name: "lowercase_invalid", in: CallType("voice"), want: false},
		{name: "unknown", in: CallType("SCREEN"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestChatTypeIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   ChatType
		want bool
	}{
		{name: "direct", in: ChatTypeDirect, want: true},
		{name: "group", in: ChatTypeGroup, want: true},
		{name: "empty", in: ChatType(""), want: false},
		{name: "channel_not_valid_for_call", in: ChatType("CHANNEL"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestCallStatusIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   CallStatus
		want bool
	}{
		{name: "pending", in: CallStatusPending, want: true},
		{name: "inprogress", in: CallStatusInProgress, want: true},
		{name: "rejected", in: CallStatusRejected, want: true},
		{name: "ended", in: CallStatusEnded, want: true},
		{name: "empty", in: CallStatus(""), want: false},
		{name: "unknown", in: CallStatus("ringing"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestCallStatusAllowsAccept(t *testing.T) {
	tests := []struct {
		name string
		in   CallStatus
		want bool
	}{
		{name: "pending_accepts", in: CallStatusPending, want: true},
		{name: "inprogress_accepts", in: CallStatusInProgress, want: true},
		{name: "rejected_rejects", in: CallStatusRejected, want: false},
		{name: "ended_rejects", in: CallStatusEnded, want: false},
		{name: "empty_rejects", in: CallStatus(""), want: false},
		{name: "unknown_rejects", in: CallStatus("bogus"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.AllowsAccept())
		})
	}
}

func TestCallStatusAllowsRingingAccepted(t *testing.T) {
	tests := []struct {
		name string
		in   CallStatus
		want bool
	}{
		{name: "pending_accepts", in: CallStatusPending, want: true},
		{name: "inprogress_rejects", in: CallStatusInProgress, want: false},
		{name: "rejected_rejects", in: CallStatusRejected, want: false},
		{name: "ended_rejects", in: CallStatusEnded, want: false},
		{name: "empty_rejects", in: CallStatus(""), want: false},
		{name: "unknown_rejects", in: CallStatus("bogus"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.AllowsRingingAccepted())
		})
	}
}

func TestCallStatusAllowsReject(t *testing.T) {
	tests := []struct {
		name string
		in   CallStatus
		want bool
	}{
		{name: "pending_accepts", in: CallStatusPending, want: true},
		{name: "inprogress_rejects", in: CallStatusInProgress, want: false},
		{name: "rejected_rejects", in: CallStatusRejected, want: false},
		{name: "ended_rejects", in: CallStatusEnded, want: false},
		{name: "empty_rejects", in: CallStatus(""), want: false},
		{name: "unknown_rejects", in: CallStatus("bogus"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.AllowsReject())
		})
	}
}

func TestCallDirectionIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   CallDirection
		want bool
	}{
		{name: "send", in: CallDirectionSend, want: true},
		{name: "recv", in: CallDirectionRecv, want: true},
		{name: "empty", in: CallDirection(""), want: false},
		{name: "uppercase_invalid", in: CallDirection("SEND"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestMediaKindIsValid(t *testing.T) {
	tests := []struct {
		name string
		in   MediaKind
		want bool
	}{
		{name: "audio", in: MediaKindAudio, want: true},
		{name: "video", in: MediaKindVideo, want: true},
		{name: "empty", in: MediaKind(""), want: false},
		{name: "uppercase_invalid", in: MediaKind("AUDIO"), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.in.IsValid())
		})
	}
}

func TestMuteTogglePayloadResolvedKind(t *testing.T) {
	tests := []struct {
		name string
		kind MediaKind
		want MediaKind
	}{
		{name: "omitted", kind: "", want: MediaKindAudio},
		{name: "whitespace", kind: "  ", want: MediaKindAudio},
		{name: "audio", kind: MediaKindAudio, want: MediaKindAudio},
		{name: "video", kind: MediaKindVideo, want: MediaKindVideo},
		{name: "padded_video", kind: "  video  ", want: MediaKindVideo},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := MuteTogglePayload{Kind: tt.kind}
			assert.Equal(t, tt.want, p.ResolvedKind())
		})
	}
}

func TestCallSignalingDataIsCallee(t *testing.T) {
	tests := []struct {
		name   string
		data   CallSignalingData
		userID string
		want   bool
	}{
		{
			name:   "matching_callee",
			data:   CallSignalingData{CalleeID: "u2"},
			userID: "u2",
			want:   true,
		},
		{
			name:   "non_matching_user",
			data:   CallSignalingData{CalleeID: "u2"},
			userID: "u3",
			want:   false,
		},
		{
			name:   "empty_user_id_never_matches",
			data:   CallSignalingData{CalleeID: "u2"},
			userID: "",
			want:   false,
		},
		{
			name:   "empty_callee_never_matches_even_empty_user",
			data:   CallSignalingData{CalleeID: ""},
			userID: "",
			want:   false,
		},
		{
			name:   "empty_callee_with_nonempty_user",
			data:   CallSignalingData{CalleeID: ""},
			userID: "u2",
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.data.IsCallee(tt.userID))
		})
	}
}

func TestCallSignalingDataIsParticipant(t *testing.T) {
	data := CallSignalingData{CallerID: "caller", CalleeID: "callee"}
	tests := []struct {
		name   string
		data   CallSignalingData
		userID string
		want   bool
	}{
		{name: "caller_is_participant", data: data, userID: "caller", want: true},
		{name: "callee_is_participant", data: data, userID: "callee", want: true},
		{name: "third_party_not_participant", data: data, userID: "other", want: false},
		{
			name:   "empty_user_matches_empty_caller",
			data:   CallSignalingData{CallerID: "", CalleeID: "callee"},
			userID: "",
			want:   true, // CallerID == userID ("" == "") short-circuits true
		},
		{
			name:   "empty_user_no_match_when_caller_set",
			data:   data,
			userID: "",
			want:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, tt.data.IsParticipant(tt.userID))
		})
	}
}

func TestCallStartEnvelopeConstants(t *testing.T) {
	assert.Equal(t, 1, MinEnvelopesPerCallStart)
	assert.Equal(t, 3, MaxEnvelopesPerCallStart)
	assert.Equal(t, 200, MaxCallStartReceiverDeviceIDLen)
	assert.Equal(t, 600, MaxCallStartCiphertextLen)
	assert.LessOrEqual(t, MinEnvelopesPerCallStart, MaxEnvelopesPerCallStart)
}

func TestCallEnumWireConstants(t *testing.T) {
	assert.Equal(t, CallType("VOICE"), CallTypeVoice)
	assert.Equal(t, CallType("VIDEO"), CallTypeVideo)
	assert.Equal(t, ChatType("DIRECT"), ChatTypeDirect)
	assert.Equal(t, ChatType("GROUP"), ChatTypeGroup)
	assert.Equal(t, CallStatus("pending"), CallStatusPending)
	assert.Equal(t, CallStatus("inprogress"), CallStatusInProgress)
	assert.Equal(t, CallStatus("rejected"), CallStatusRejected)
	assert.Equal(t, CallStatus("ended"), CallStatusEnded)
	assert.Equal(t, CallDirection("send"), CallDirectionSend)
	assert.Equal(t, CallDirection("recv"), CallDirectionRecv)
	assert.Equal(t, MediaKind("audio"), MediaKindAudio)
	assert.Equal(t, MediaKind("video"), MediaKindVideo)
}
