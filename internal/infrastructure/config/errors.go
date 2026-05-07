// Package config loads and validates runtime configuration from environment
// variables (and an optional .env file) into strongly typed structs.
package config

import (
	"errors"
	"fmt"
)

// ErrMissingField is returned when a required configuration field is empty.
var ErrMissingField = errors.New("config: missing required field")

// ErrInvalidValue is returned when a configuration field has an out-of-range
// or otherwise invalid value (e.g. zero pool size, negative port).
var ErrInvalidValue = errors.New("config: invalid value")

// missingField wraps ErrMissingField with the offending field name.
func missingField(name string) error {
	return fmt.Errorf("%w: %s", ErrMissingField, name)
}

// invalidValue wraps ErrInvalidValue with the offending field name and reason.
func invalidValue(name, reason string) error {
	return fmt.Errorf("%w: %s (%s)", ErrInvalidValue, name, reason)
}
