package group

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJoinPolicyUnmarshalJSON(t *testing.T) {
	tests := []struct {
		in   string
		want JoinPolicy
	}{
		{`1`, JoinPolicyInviteOnly},
		{`2`, JoinPolicyAnyone},
		{`"INVITE_ONLY"`, JoinPolicyInviteOnly},
		{`"ANYONE"`, JoinPolicyAnyone},
		{`"GROUP_JOIN_POLICY_UNSPECIFIED"`, JoinPolicyUnspecified},
		{`null`, JoinPolicyUnspecified},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			var p JoinPolicy
			require.NoError(t, json.Unmarshal([]byte(tt.in), &p))
			assert.Equal(t, tt.want, p)
		})
	}
}

func TestMemberRoleUnmarshalJSON(t *testing.T) {
	tests := []struct {
		in   string
		want MemberRole
	}{
		{`1`, MemberRoleOwner},
		{`3`, MemberRoleMember},
		{`"OWNER"`, MemberRoleOwner},
		{`"ADMIN"`, MemberRoleAdmin},
		{`"MEMBER"`, MemberRoleMember},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			var r MemberRole
			require.NoError(t, json.Unmarshal([]byte(tt.in), &r))
			assert.Equal(t, tt.want, r)
		})
	}
}

func TestJoinPolicyUnmarshalJSON_UnknownName_Errors(t *testing.T) {
	var p JoinPolicy
	assert.Error(t, json.Unmarshal([]byte(`"NOPE"`), &p))
}
