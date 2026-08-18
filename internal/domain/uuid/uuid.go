package uuid

import stduuid "github.com/google/uuid"

func IsValidV7(s string) bool {
	if s == "" {
		return false
	}
	id, err := stduuid.Parse(s)
	return err == nil && id.Version() == 7
}

func CompareV7(a, b string) int {
	switch {
	case a == b:
		return 0
	case a < b:
		return -1
	default:
		return 1
	}
}
