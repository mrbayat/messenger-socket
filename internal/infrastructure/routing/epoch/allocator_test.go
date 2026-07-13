package epoch

import (
	"sync"
	"testing"

	"socket-gateway-service/internal/domain/routing"
)

func TestNextStrictlyIncreasingPerSocket(t *testing.T) {
	a := NewAllocator(16)
	var last routing.Epoch
	for range 100 {
		e := a.Next("s")
		if e <= last {
			t.Fatalf("epoch not strictly increasing: %d after %d", e, last)
		}
		last = e
	}
	// A different socket starts its own sequence.
	if a.Next("other") != 1 {
		t.Fatal("per-socket counters must be independent")
	}
	a.Forget("s")
	if a.Next("s") != 1 {
		t.Fatal("Forget must reset the counter")
	}
}

// Concurrent Next on the SAME socket must yield unique, gap-free epochs.
func TestNextConcurrentUnique(t *testing.T) {
	a := NewAllocator(16)
	const n = 1000
	seen := make([]routing.Epoch, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(i int) { defer wg.Done(); seen[i] = a.Next("hot") }(i)
	}
	wg.Wait()
	set := make(map[routing.Epoch]struct{}, n)
	for _, e := range seen {
		if _, dup := set[e]; dup {
			t.Fatalf("duplicate epoch %d under concurrency", e)
		}
		set[e] = struct{}{}
	}
	if len(set) != n {
		t.Fatalf("expected %d unique epochs, got %d", n, len(set))
	}
}
