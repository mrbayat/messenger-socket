// Package ratelimit (application ring) owns the two policies the domain
// limiter must NOT: fail-open on L2 failure, and observability
// (metrics + sampled logging). It depends only on the domain ports
// (ratelimit.RateLimiter, ratelimit.Metrics) — never on go-redis or
// socket.io.
//
// The delivery middleware calls Service.Allow, which always returns a
// Decision (no error): a store failure is translated into ALLOW here so a
// Redis outage can never freeze the chat.
package ratelimit

import (
	"context"
	"sync/atomic"
	"time"

	domain "socket-gateway-service/internal/domain/ratelimit"
	"socket-gateway-service/pkg/logger"
)

// Service is the application-facing limiter. Stateless beyond its
// dependencies + sampling counters; safe for concurrent use.
type Service struct {
	limiter domain.RateLimiter
	metrics domain.Metrics

	enabled         bool
	denySampleN     uint64
	failOpenSampleN uint64

	denyCounter     atomic.Uint64
	failOpenCounter atomic.Uint64
}

// NewService wires the application limiter over the domain RateLimiter
// (the tiered L1+L2 limiter) and the metrics port.
//
//   - enabled=false makes Allow a pure pass-through (the composition root
//     also skips installing the middleware; this is defence in depth).
//   - denySampleN / failOpenSampleN: log 1 in N denials / fail-opens to
//     avoid log floods under abuse or a store outage. <=1 logs every one.
func NewService(limiter domain.RateLimiter, metrics domain.Metrics, enabled bool, denySampleN, failOpenSampleN uint64) *Service {
	if metrics == nil {
		metrics = domain.NoopMetrics{}
	}
	return &Service{
		limiter:         limiter,
		metrics:         metrics,
		enabled:         enabled,
		denySampleN:     denySampleN,
		failOpenSampleN: failOpenSampleN,
	}
}

// Allow decides whether an event may proceed. Never returns an error:
// a store failure fails open (allow) + records the metric + a sampled
// warning. Latency is measured across the whole decision and observed.
func (s *Service) Allow(ctx context.Context, event, userID, ip string) domain.Decision {
	if !s.enabled {
		return domain.Allow()
	}

	start := time.Now()
	dec, err := s.limiter.Allow(ctx, event, userID, ip)
	latency := time.Since(start)

	if err != nil {
		// FAIL-OPEN: availability wins over strictness. Allow the event,
		// count it, and sample a warn (alert-worthy — a sustained rate
		// means Redis is unhealthy).
		s.metrics.IncFailOpen(event)
		if s.sampled(&s.failOpenCounter, s.failOpenSampleN) {
			logger.Warn("ratelimit: L2 store unreachable; failing open",
				"event", event, "err", err)
		}
		s.metrics.ObserveDecision(event, true, domain.LimitedByNone, latency)
		return domain.Allow()
	}

	s.metrics.ObserveDecision(event, dec.Allowed, dec.LimitedBy, latency)
	if !dec.Allowed && s.sampled(&s.denyCounter, s.denySampleN) {
		logger.Info("ratelimit: event denied",
			"event", event,
			"limited_by", string(dec.LimitedBy),
			"retry_after_ms", dec.RetryAfter.Milliseconds())
	}
	return dec
}

// Enabled reports whether limiting is active (the composition root uses
// this to decide whether to install the middleware).
func (s *Service) Enabled() bool { return s.enabled }

// sampled returns true for 1 in every n calls (n<=1 → always true). Uses
// an atomic counter so it is safe + cheap under concurrency.
func (s *Service) sampled(counter *atomic.Uint64, n uint64) bool {
	if n <= 1 {
		return true
	}
	return counter.Add(1)%n == 0
}
