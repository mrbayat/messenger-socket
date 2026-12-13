// Package validate holds the field-level checks shared by the inbound
// payload Validate methods. Every error is prefixed with the wire field
// name ("callRoomId: required") and is for server-side observability
// only: handlers turn any non-nil result into a categorical BAD_REQUEST.
//
// The helpers do not trim. Callers that accept padded input pass
// strings.TrimSpace(v) and must use the trimmed value downstream too.
package validate

import (
	"errors"
	"fmt"

	domainciphertext "socket-gateway-service/internal/domain/ciphertext"
	domainuuid "socket-gateway-service/internal/domain/uuid"
)

// Required fails when value is empty.
func Required(field, value string) error {
	if value == "" {
		return errors.New(field + ": required")
	}
	return nil
}

// UUIDv7 fails when value is empty or not a canonical UUIDv7.
func UUIDv7(field, value string) error {
	if value == "" {
		return errors.New(field + ": required")
	}
	if !domainuuid.IsValidV7(value) {
		return fmt.Errorf("%s: must be a valid uuidv7 (got %q)", field, value)
	}
	return nil
}

// TIMEUUID fails when value is empty or not a canonical UUID v1.
func TIMEUUID(field, value string) error {
	if value == "" {
		return errors.New(field + ": required")
	}
	if !domainuuid.IsValidV1(value) {
		return fmt.Errorf("%s: must be a valid timeuuid (got %q)", field, value)
	}
	return nil
}

// OptionalUUIDv7 is UUIDv7 with an empty value allowed.
func OptionalUUIDv7(field, value string) error {
	if value == "" {
		return nil
	}
	return UUIDv7(field, value)
}

// OptionalTIMEUUID is TIMEUUID with an empty value allowed.
func OptionalTIMEUUID(field, value string) error {
	if value == "" {
		return nil
	}
	return TIMEUUID(field, value)
}

// Field prefixes err with the field name; nil stays nil.
func Field(field string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%s: %w", field, err)
}

// DeviceCiphertexts checks a per-device ciphertext list of n items: the
// count bounds, then each item's deviceId (UUIDv7) and ciphertext. An
// empty list stops there; every other violation is joined.
func DeviceCiphertexts(field string, n, minItems, maxItems int, item func(i int) (deviceID, ciphertext string)) error {
	if n < minItems {
		return errors.New(field + ": required and must be non-empty")
	}

	var errs []error
	if n > maxItems {
		errs = append(errs, fmt.Errorf("%s: count exceeds maximum of %d", field, maxItems))
	}
	for i := range n {
		deviceID, ciphertext := item(i)
		errs = append(errs,
			UUIDv7(fmt.Sprintf("%s[%d].deviceId", field, i), deviceID),
			Field(fmt.Sprintf("%s[%d].ciphertext", field, i), domainciphertext.Validate(ciphertext)),
		)
	}
	return errors.Join(errs...)
}
