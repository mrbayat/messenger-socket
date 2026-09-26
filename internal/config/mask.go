package config

import "fmt"

// MaskSecret renders a secret as **** (N chars) so logs never print the value.
func MaskSecret(value string) string {
	return fmt.Sprintf("**** (%d chars)", len(value))
}
