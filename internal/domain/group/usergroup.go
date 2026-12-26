package group

// UserGroup is one user_groups row for a user: membership may be
// inactive after leave/remove (is_active=false) while the row remains.
// JoinedAt is RFC3339Nano UTC, or empty when the upstream value is unset.
type UserGroup struct {
	GroupID   string
	IsActive  bool
	CreatedBy string
	JoinedAt  string
}

// ActiveGroupIDs returns group IDs with IsActive true. Empty input →
// empty non-nil slice.
func ActiveGroupIDs(groups []UserGroup) []string {
	out := make([]string, 0, len(groups))
	for _, g := range groups {
		if g.IsActive && g.GroupID != "" {
			out = append(out, g.GroupID)
		}
	}
	return out
}
