package config

// JWTConfig holds the secrets used to verify inbound JWTs. Today the
// only consumer is the mobile access-token resume flow
// (auth:access-token:resume), which verifies the client-supplied access
// token with MobileAccessSecret.
//
// The secret is env-sourced (never hardcoded). It is intentionally NOT
// part of the hard Config.Validate chain: an empty secret makes the
// verifier fail closed (every resume rejected) and is warned about at
// construction, so a deployment that never uses the resume flow is not
// forced to set it just to boot.
type JWTConfig struct {
	// MobileAccessSecret is the HMAC (HS256) shared secret the mobile
	// auth service signs access tokens with. Read from
	// JWT_MOBILE_ACCESS_SECRET.
	MobileAccessSecret string `mapstructure:"JWT_MOBILE_ACCESS_SECRET"`
}
