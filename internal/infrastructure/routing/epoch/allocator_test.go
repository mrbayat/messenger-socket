package epoch

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/routing"
)

func TestNext_StrictlyIncreasingPerSocket(t *testing.T) {
	a := NewAllocator(64)
	const sock routing.SocketID = "socket-a"

	for want := uint64(1); want <= 100; want++ {
		got := a.Next(sock)
		assert.Equal(t, routing.Epoch(want), got, "epochs are strictly increasing from 1")
	}
}

func TestNext_IndependentPerSocket(t *testing.T) {
	a := NewAllocator(64)
	assert.Equal(t, routing.Epoch(1), a.Next("a"))
	assert.Equal(t, routing.Epoch(1), a.Next("b"), "distinct socket has its own counter")
	assert.Equal(t, routing.Epoch(2), a.Next("a"))
	assert.Equal(t, routing.Epoch(2), a.Next("b"))
}

func TestForget_ResetsCounter(t *testing.T) {
	a := NewAllocator(64)
	assert.Equal(t, routing.Epoch(1), a.Next("a"))
	assert.Equal(t, routing.Epoch(2), a.Next("a"))

	a.Forget("a")
	assert.Equal(t, routing.Epoch(1), a.Next("a"), "after Forget the counter restarts at 1")
}

func TestForget_UnknownSocketNoPanic(t *testing.T) {
	a := NewAllocator(64)
	assert.NotPanics(t, func() { a.Forget("never-seen") })
}

func TestNewAllocator_ShardSizing(t *testing.T) {
	tests := []struct {
		in       int
		wantSize int
	}{
		{in: 0, wantSize: 64},    // non-positive defaults to 64 (already pow2)
		{in: -5, wantSize: 64},   // negative defaults to 64
		{in: 1, wantSize: 1},     // already power of two
		{in: 3, wantSize: 4},     // rounded up to next power of two
		{in: 8, wantSize: 8},     // exact power of two
		{in: 100, wantSize: 128}, // rounded up
	}
	for _, tc := range tests {
		a := NewAllocator(tc.in)
		assert.Equalf(t, tc.wantSize, len(a.shards), "NewAllocator(%d)", tc.in)
	}
}

func TestNext_ConcurrentSameSocketUniqueEpochs(t *testing.T) {
	a := NewAllocator(64)
	const n = 2000
	const sock routing.SocketID = "hot-socket"

	seen := make([]routing.Epoch, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			seen[i] = a.Next(sock)
		}(i)
	}
	wg.Wait()

	// Every epoch in 1..n must appear exactly once (no dup, no gap).
	counts := make(map[routing.Epoch]int, n)
	for _, e := range seen {
		counts[e]++
	}
	require.Len(t, counts, n, "all epochs distinct")
	for want := uint64(1); want <= n; want++ {
		assert.Equalf(t, 1, counts[routing.Epoch(want)], "epoch %d appears exactly once", want)
	}
}
