package dedup

import (
	"strconv"
	"sync"
	"testing"
	"time"
)

func TestSeenDedups(t *testing.T) {
	s := NewTTLSet(1024, time.Minute, nil)
	if s.Seen("k") {
		t.Fatal("first Seen must be false")
	}
	if !s.Seen("k") {
		t.Fatal("second Seen must be true")
	}
	if s.Seen("other") {
		t.Fatal("distinct key must be unseen")
	}
}

func TestSeenExpires(t *testing.T) {
	now := time.Unix(0, 0)
	clock := func() time.Time { return now }
	s := NewTTLSet(1024, 10*time.Second, clock)
	s.Seen("k")
	now = now.Add(11 * time.Second) // past TTL
	if s.Seen("k") {
		t.Fatal("expired key must be treated as unseen")
	}
}

// Concurrent Seen on distinct keys must be race-free and count exactly one
// "first" per key.
func TestSeenConcurrent(t *testing.T) {
	s := NewTTLSet(1<<16, time.Minute, nil)
	const n = 2000
	var firsts int64
	var mu sync.Mutex
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			if !s.Seen("key-" + strconv.Itoa(i)) {
				mu.Lock()
				firsts++
				mu.Unlock()
			}
		}(i)
	}
	wg.Wait()
	if firsts != n {
		t.Fatalf("expected %d unique firsts, got %d", n, firsts)
	}
}
