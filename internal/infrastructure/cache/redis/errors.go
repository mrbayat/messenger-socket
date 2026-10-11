// Package redis adapts go-redis/v9 to the application's Cache port.
package redis

import "github.com/redis/go-redis/v9"

// ErrClientClosed is returned by methods called after Close. It is
// go-redis's own closed-client error, so a command that races with Close
// and fails inside the driver reports the same sentinel.
var ErrClientClosed = redis.ErrClosed
