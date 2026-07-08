// Package ratelimit (interface/delivery ring) adapts the application rate
// limiter onto Socket.IO. It installs a per-socket `client.Use` middleware
// that, for every inbound event, asks the limiter whether the event may
// proceed and maps the Decision onto Socket.IO responses.
//
// Identity binding: userID + IP are resolved ONCE at connection time (from
// the authenticated session the connect hook already stored) and closed
// over by the middleware — never re-read from event payloads, per the
// trust model. The header helpers below are the fallback for the IP when
// the session did not capture it.
package ratelimit

import (
	"context"
	"errors"
	"strings"

	"github.com/zishang520/socket.io/v2/socket"

	domain "socket-gateway-service/internal/domain/ratelimit"
)

// errRateLimited is the sentinel passed to next() to DROP a throttled
// event. It rides the reserved Socket.IO "error" channel, which the
// application client ignores (it dispatches on our own payloads). It MUST
// NOT be wired to a disconnect — only genuine auth violations disconnect.
var errRateLimited = errors.New("rate_limited")

// Decider is the application limiter the middleware calls. The application
// ratelimit.Service satisfies it. Kept as a local interface so the
// delivery ring depends on a behaviour, not a concrete type.
type Decider interface {
	Allow(ctx context.Context, event, userID, ip string) domain.Decision
}

// Attach installs the rate-limit middleware on one socket for the given
// bound identity. Call it from the connection handler AFTER the auth
// middleware so only authenticated events are limited.
//
// On rejection it (1) emits a client-facing "rate_limit_exceeded" event,
// (2) answers the ack if the event carried one (so the client is not left
// hanging until ack timeout), and (3) calls next(errRateLimited) to drop
// the event without disconnecting.
func Attach(s *socket.Socket, userID, ip string, rl Decider) {
	s.Use(func(ev []any, next func(error)) {
		if len(ev) == 0 {
			next(nil)
			return
		}
		event, _ := ev[0].(string)

		dec := rl.Allow(context.Background(), event, userID, ip)
		if dec.Allowed {
			next(nil)
			return
		}

		retryAfterSec := int(dec.RetryAfter.Seconds())
		_ = s.Emit("rate_limit_exceeded", map[string]any{
			"event":       event,
			"limited_by":  string(dec.LimitedBy),
			"retry_after": retryAfterSec,
		})
		// Answer the ack if present so a client using emitWithAck does not
		// block until its ack timeout. The framework appends the ack as the
		// LAST element of ev.
		if ack, ok := ev[len(ev)-1].(socket.Ack); ok {
			ack([]any{map[string]any{
				"error":       "rate_limited",
				"retry_after": retryAfterSec,
			}}, nil)
		}
		next(errRateLimited) // drop the event; does NOT disconnect
	})
}

// headerCI is a case-insensitive lookup over the handshake header map,
// surviving HTTP/1.1 vs HTTP/2 header-canonicalization differences.
func headerCI(h map[string][]string, name string) string {
	for k, v := range h {
		if strings.EqualFold(k, name) && len(v) > 0 {
			return v[0]
		}
	}
	return ""
}

// ClientIP extracts the real client IP from APISIX-set headers. NEVER use
// Handshake().Address — that is the proxy hop, not the client. Prefers the
// trusted single-hop X-Real-IP, falling back to the first X-Forwarded-For
// token.
func ClientIP(h map[string][]string) string {
	if ip := headerCI(h, "X-Real-IP"); ip != "" {
		return ip
	}
	if xff := headerCI(h, "X-Forwarded-For"); xff != "" {
		if i := strings.IndexByte(xff, ','); i >= 0 {
			return strings.TrimSpace(xff[:i])
		}
		return strings.TrimSpace(xff)
	}
	return ""
}
