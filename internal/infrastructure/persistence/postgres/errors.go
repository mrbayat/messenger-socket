// Package postgres adapts pgx/v5 + pgxpool to the application's Database port.
package postgres

import "errors"

// ErrPoolClosed is returned by methods called after Close.
var ErrPoolClosed = errors.New("postgres: pool is closed")
