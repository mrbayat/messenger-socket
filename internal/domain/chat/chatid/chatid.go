package chatid

import (
	"errors"
	"fmt"
)

const (
	MinLen = 20
	MaxLen = 100
)

var ErrRequired = errors.New("required")

func Validate(s string) error {
	if s == "" {
		return ErrRequired
	}
	if len(s) < MinLen {
		return fmt.Errorf("below minimum length of %d", MinLen)
	}
	if len(s) > MaxLen {
		return fmt.Errorf("exceeds maximum length of %d", MaxLen)
	}
	return nil
}
