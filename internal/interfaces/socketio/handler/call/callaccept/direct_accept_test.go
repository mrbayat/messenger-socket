package callaccept

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"socket-gateway-service/internal/domain/call"
)

func TestClassifyDirectAccept(t *testing.T) {
	const (
		caller = "caller-device"
		mobile = "b-mobile"
		web    = "b-web"
	)

	tests := []struct {
		name    string
		members []call.CallMember
		session string
		want    directAcceptGate
	}{
		{
			name:    "empty_first_accept",
			members: nil,
			session: mobile,
			want:    directAcceptFirst,
		},
		{
			name:    "caller_leftover_still_first",
			members: []call.CallMember{{UserID: "a", DeviceID: caller}},
			session: mobile,
			want:    directAcceptFirst,
		},
		{
			name:    "empty_device_skipped",
			members: []call.CallMember{{UserID: "b", DeviceID: ""}},
			session: mobile,
			want:    directAcceptFirst,
		},
		{
			name:    "same_device_retry",
			members: []call.CallMember{{UserID: "b", DeviceID: mobile}},
			session: mobile,
			want:    directAcceptSameDevice,
		},
		{
			name: "same_device_wins_over_other",
			members: []call.CallMember{
				{UserID: "b", DeviceID: web},
				{UserID: "b", DeviceID: mobile},
			},
			session: mobile,
			want:    directAcceptSameDevice,
		},
		{
			name:    "other_device_already_accepted",
			members: []call.CallMember{{UserID: "b", DeviceID: mobile}},
			session: web,
			want:    directAcceptOtherDevice,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := classifyDirectAccept(tt.members, tt.session, caller)
			assert.Equal(t, tt.want, got)
		})
	}
}
