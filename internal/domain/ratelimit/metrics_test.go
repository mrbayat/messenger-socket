package ratelimit

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
)

func TestNoopMetricsImplementsMetrics(t *testing.T) {
	var _ Metrics = NoopMetrics{}
}

func TestNoopMetricsMethodsAreSafe(t *testing.T) {
	m := NoopMetrics{}
	assert.NotPanics(t, func() {
		m.ObserveDecision("evt", true, LimitedByNone, 5*time.Millisecond)
		m.ObserveDecision("evt", false, LimitedByUser, 0)
		m.IncL1Hit("evt")
		m.IncL2Lease("evt")
		m.IncL2Error("evt")
		m.IncFailOpen("evt")
	})
}
