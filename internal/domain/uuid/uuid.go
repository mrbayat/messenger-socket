package uuid

import (
	"bytes"

	stduuid "github.com/google/uuid"
)

// IsValidV7 accepts only the canonical form (36 chars, lowercase, hyphenated).
// stduuid.Parse also accepts urn:uuid:, {braced}, unhyphenated and uppercase
// forms; those would be stored and compared as different strings.
func IsValidV7(s string) bool {
	if len(s) != 36 {
		return false
	}
	id, err := stduuid.Parse(s)
	return err == nil && id.Version() == 7 && id.String() == s
}

// IsValidV1 accepts only the canonical form (36 chars, lowercase,
// hyphenated) of a UUID version 1 (TIMEUUID).
func IsValidV1(s string) bool {
	if len(s) != 36 {
		return false
	}
	id, err := stduuid.Parse(s)
	return err == nil && id.Version() == 1 && id.String() == s
}

// CompareV7 orders two UUIDv7 values by their 128-bit value, so a
// non-canonical value already persisted still compares correctly.
// Unparseable input falls back to plain string order.
func CompareV7(a, b string) int {
	ida, errA := stduuid.Parse(a)
	idb, errB := stduuid.Parse(b)
	if errA == nil && errB == nil {
		return bytes.Compare(ida[:], idb[:])
	}
	switch {
	case a == b:
		return 0
	case a < b:
		return -1
	default:
		return 1
	}
}
