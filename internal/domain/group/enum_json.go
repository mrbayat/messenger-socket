package group

import (
	"encoding/json"
	"fmt"
)

// UnmarshalJSON accepts both protojson enum names and numeric wire
// values so a Redis hit written by group-service still decodes.
func (r *MemberRole) UnmarshalJSON(b []byte) error {
	n, name, err := decodeEnumJSON(b)
	if err != nil {
		return err
	}
	if name == "" {
		*r = MemberRole(n)
		return nil
	}
	switch name {
	case "OWNER":
		*r = MemberRoleOwner
	case "ADMIN":
		*r = MemberRoleAdmin
	case "MEMBER":
		*r = MemberRoleMember
	case "GROUP_MEMBER_ROLE_UNSPECIFIED", "UNSPECIFIED":
		*r = MemberRoleUnspecified
	default:
		return fmt.Errorf("group: unknown member role %q", name)
	}
	return nil
}

// UnmarshalJSON accepts both protojson enum names and numeric wire
// values so a Redis hit written by group-service still decodes.
func (p *JoinPolicy) UnmarshalJSON(b []byte) error {
	n, name, err := decodeEnumJSON(b)
	if err != nil {
		return err
	}
	if name == "" {
		*p = JoinPolicy(n)
		return nil
	}
	switch name {
	case "INVITE_ONLY":
		*p = JoinPolicyInviteOnly
	case "ANYONE":
		*p = JoinPolicyAnyone
	case "GROUP_JOIN_POLICY_UNSPECIFIED", "UNSPECIFIED":
		*p = JoinPolicyUnspecified
	default:
		return fmt.Errorf("group: unknown join policy %q", name)
	}
	return nil
}

func decodeEnumJSON(b []byte) (n int32, name string, err error) {
	if len(b) == 0 || string(b) == "null" {
		return 0, "", nil
	}
	if b[0] == '"' {
		if err := json.Unmarshal(b, &name); err != nil {
			return 0, "", err
		}
		return 0, name, nil
	}
	if err := json.Unmarshal(b, &n); err != nil {
		return 0, "", err
	}
	return n, "", nil
}

var (
	_ json.Unmarshaler = (*MemberRole)(nil)
	_ json.Unmarshaler = (*JoinPolicy)(nil)
)
