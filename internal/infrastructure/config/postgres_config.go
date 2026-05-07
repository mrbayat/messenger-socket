package config

import (
	"fmt"
	"net/url"
	"time"
)

// PostgresConfig captures everything needed to construct a high-throughput
// pgxpool. Pool sizing knobs are sourced from env so DBAs can tune them
// without a code change.
type PostgresConfig struct {
	Host             string        `mapstructure:"POSTGRES_HOST"`
	Port             int           `mapstructure:"POSTGRES_PORT"`
	User             string        `mapstructure:"POSTGRES_USER"`
	Password         string        `mapstructure:"POSTGRES_PASSWORD"`
	DB               string        `mapstructure:"POSTGRES_DB"`
	MaxConns         int32         `mapstructure:"POSTGRES_MAX_CONNS"`
	MinConns         int32         `mapstructure:"POSTGRES_MIN_CONNS"`
	MaxConnLifetime  time.Duration `mapstructure:"POSTGRES_MAX_CONN_LIFETIME"`
	MaxConnIdleTime  time.Duration `mapstructure:"POSTGRES_MAX_CONN_IDLE_TIME"`
}

// DSN renders a libpq-compatible URL that pgxpool.ParseConfig accepts.
// Password is URL-escaped so special characters do not break the URL.
func (c PostgresConfig) DSN() string {
	u := url.URL{
		Scheme: "postgres",
		User:   url.UserPassword(c.User, c.Password),
		Host:   fmt.Sprintf("%s:%d", c.Host, c.Port),
		Path:   c.DB,
	}
	q := u.Query()
	q.Set("sslmode", "disable")
	u.RawQuery = q.Encode()
	return u.String()
}

// Validate enforces field presence and pool-sizing sanity.
func (c PostgresConfig) Validate() error {
	if c.Host == "" {
		return missingField("POSTGRES_HOST")
	}
	if c.Port <= 0 || c.Port > 65535 {
		return invalidValue("POSTGRES_PORT", "must be in range 1..65535")
	}
	if c.User == "" {
		return missingField("POSTGRES_USER")
	}
	if c.DB == "" {
		return missingField("POSTGRES_DB")
	}
	if c.MaxConns <= 0 {
		return invalidValue("POSTGRES_MAX_CONNS", "must be > 0")
	}
	if c.MinConns < 0 || c.MinConns > c.MaxConns {
		return invalidValue("POSTGRES_MIN_CONNS", "must be in range 0..POSTGRES_MAX_CONNS")
	}
	if c.MaxConnLifetime <= 0 {
		return invalidValue("POSTGRES_MAX_CONN_LIFETIME", "must be > 0")
	}
	if c.MaxConnIdleTime <= 0 {
		return invalidValue("POSTGRES_MAX_CONN_IDLE_TIME", "must be > 0")
	}
	return nil
}
