package dedup

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeen_DedupsWithinTTL(t *testing.T) {
	s := NewTTLSet(1024, time.Minute, nil)
	assert.False(t, s.Seen("k"), "first Seen must be false (newly recorded)")
	assert.True(t, s.Seen("k"), "second Seen within TTL must be true")
	assert.True(t, s.Seen("k"), "still seen on repeat")
}

func TestSeen_DistinctKeysIndependent(t *testing.T) {
	s := NewTTLSet(1024, time.Minute, nil)
	assert.False(t, s.Seen("a"))
	assert.False(t, s.Seen("b"), "a distinct key is independently unseen")
	assert.True(t, s.Seen("a"))
	assert.True(t, s.Seen("b"))
}

func TestSeen_ExpiresAfterTTL(t *testing.T) {
	now := time.Unix(1000, 0)
	clock := func() time.Time { return now }
	s := NewTTLSet(1024, 10*time.Second, clock)

	assert.False(t, s.Seen("k"))
	assert.True(t, s.Seen("k"), "seen before expiry")

	now = now.Add(11 * time.Second) // past TTL
	assert.False(t, s.Seen("k"), "expired key is treated as unseen and re-recorded")
	assert.True(t, s.Seen("k"), "re-recorded key is seen again")
}

func TestSeen_ExactTTLBoundary(t *testing.T) {
	now := time.Unix(0, 0)
	clock := func() time.Time { return now }
	ttl := 10 * time.Second
	s := NewTTLSet(1024, ttl, clock)

	s.Seen("k") // expiry = now + ttl
	// At exactly expiry, the check `exp > now` is false → treated as
	// expired (unseen).
	now = now.Add(ttl)
	assert.False(t, s.Seen("k"), "at exact expiry the entry is no longer seen")
}

func TestNewTTLSet_NilClockDefaults(t *testing.T) {
	s := NewTTLSet(1024, time.Minute, nil)
	require.NotNil(t, s.now)
	assert.False(t, s.Seen("x"))
}

func TestNewTTLSet_MinimumCapacity(t *testing.T) {
	// maxEntries below the shard count is bumped to the shard count so
	// every shard gets at least one slot.
	s := NewTTLSet(1, time.Minute, nil)
	assert.GreaterOrEqual(t, s.maxPerShd, 1)
	// Basic dedup still functions at minimum capacity.
	assert.False(t, s.Seen("k"))
	assert.True(t, s.Seen("k"))
}

func TestSeen_ConcurrentDistinctKeys(t *testing.T) {
	s := NewTTLSet(1<<16, time.Minute, nil)
	const n = 2000
	var firsts int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			if !s.Seen("key-" + strconv.Itoa(i)) {
				atomic.AddInt64(&firsts, 1)
			}
		}(i)
	}
	wg.Wait()
	assert.Equal(t, int64(n), firsts, "each distinct key must be a unique first-seen")
}

func TestSeen_ConcurrentSameKeyOneFirst(t *testing.T) {
	s := NewTTLSet(1<<16, time.Minute, nil)
	const n = 1000
	var firsts int64
	var wg sync.WaitGroup
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func() {
			defer wg.Done()
			if !s.Seen("same-key") {
				atomic.AddInt64(&firsts, 1)
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, int64(1), firsts, "exactly one goroutine records the first Seen")
}
