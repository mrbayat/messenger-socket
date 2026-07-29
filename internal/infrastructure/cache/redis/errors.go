// Package redis adapts go-redis/v9 to the application's Cache port.
package redis

import "errors"

// ErrClientClosed is returned by methods called after Close.
var ErrClientClosed = errors.New("redis: client is closed")
