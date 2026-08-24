package ciphertext

import (
	"encoding/base64"
	"errors"
	"fmt"
)

const (
	MinLen = 1
	MaxLen = 65536
)

var (
	ErrRequired      = errors.New("required")
	ErrInvalidBase64 = errors.New("invalid-base64")
)

func Validate(s string) error {
	if s == "" {
		return ErrRequired
	}
	if len(s) > MaxLen {
		return fmt.Errorf("exceeds maximum length of %d", MaxLen)
	}
	if _, err := base64.StdEncoding.DecodeString(s); err != nil {
		return ErrInvalidBase64
	}
	return nil
}
