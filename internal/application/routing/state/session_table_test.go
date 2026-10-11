package state

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/routing"
)

// mkSession builds a valid domain session for table tests.
func mkSession(t *testing.T, user, device, socket, node string) routing.Session {
	t.Helper()
	s, err := routing.NewSession(
		routing.UserID(user), routing.DeviceID(device), routing.SocketID(socket),
		routing.NodeID(node), 1, time.Unix(0, 0), nil,
	)
	require.NoError(t, err)
	return s
}

func TestNewSessionTable_ShardCountRoundsUpToPowerOfTwo(t *testing.T) {
	tests := []struct {
		name       string
		in         int
		wantShards int
	}{
		{"zero defaults to 64", 0, 64},
		{"negative defaults to 64", -5, 64},
		{"one stays one", 1, 1},
		{"exact power of two", 8, 8},
		{"rounds up 3 to 4", 3, 4},
		{"rounds up 17 to 32", 17, 32},
		{"rounds up 100 to 128", 100, 128},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tbl := NewSessionTable(tt.in)
			assert.Len(t, tbl.shards, tt.wantShards)
			assert.Equal(t, uint32(tt.wantShards-1), tbl.mask)
			// every shard must be initialised
			for i, sh := range tbl.shards {
				require.NotNilf(t, sh, "shard %d nil", i)
				require.NotNilf(t, sh.m, "shard %d map nil", i)
			}
		})
	}
}

func TestSessionTable_PutGetRemove(t *testing.T) {
	tbl := NewSessionTable(16)
	s := mkSession(t, "u1", "d1", "sock-1", "nodeA")

	// Get before Put: not found.
	_, ok := tbl.Get("sock-1")
	assert.False(t, ok)

	tbl.Put(s)
	assert.Equal(t, 1, tbl.Len())

	got, ok := tbl.Get("sock-1")
	require.True(t, ok)
	assert.Equal(t, s, got)

	// Remove returns the stored value and reports found.
	removed, ok := tbl.Remove("sock-1")
	require.True(t, ok)
	assert.Equal(t, s, removed)
	assert.Equal(t, 0, tbl.Len())

	// Second remove is a no-op (not found).
	_, ok = tbl.Remove("sock-1")
	assert.False(t, ok)
}

func TestSessionTable_PutReplacesExisting(t *testing.T) {
	tbl := NewSessionTable(8)
	first := mkSession(t, "u1", "d1", "sock-1", "nodeA")
	tbl.Put(first)

	// Same socket id, different node -> replace, not grow.
	second := first
	second.NodeID = "nodeB"
	tbl.Put(second)

	assert.Equal(t, 1, tbl.Len())
	got, ok := tbl.Get("sock-1")
	require.True(t, ok)
	assert.Equal(t, routing.NodeID("nodeB"), got.NodeID)
}

func TestSessionTable_RemoveMissingIsNoop(t *testing.T) {
	tbl := NewSessionTable(4)
	tbl.Put(mkSession(t, "u1", "d1", "sock-1", "nodeA"))

	got, ok := tbl.Remove("does-not-exist")
	assert.False(t, ok)
	assert.Equal(t, routing.Session{}, got)
	assert.Equal(t, 1, tbl.Len())
}

func TestSessionTable_LenCountsAcrossShards(t *testing.T) {
	tbl := NewSessionTable(16)
	const n = 500
	for i := 0; i < n; i++ {
		tbl.Put(mkSession(t, "u", "d", fmt.Sprintf("sock-%d", i), "nodeA"))
	}
	assert.Equal(t, n, tbl.Len())
}

func TestSessionTable_Snapshot(t *testing.T) {
	tbl := NewSessionTable(16)
	want := map[routing.SocketID]routing.Session{}
	for i := 0; i < 50; i++ {
		s := mkSession(t, "u", "d", fmt.Sprintf("sock-%d", i), "nodeA")
		want[s.SocketID] = s
		tbl.Put(s)
	}

	snap := tbl.Snapshot()
	assert.Len(t, snap, len(want))

	// Snapshot content matches the table regardless of ordering.
	gotByID := make(map[routing.SocketID]routing.Session, len(snap))
	for _, s := range snap {
		gotByID[s.SocketID] = s
	}
	assert.Equal(t, want, gotByID)
}

func TestSessionTable_SnapshotEmpty(t *testing.T) {
	tbl := NewSessionTable(8)
	snap := tbl.Snapshot()
	assert.NotNil(t, snap)
	assert.Empty(t, snap)
}

func TestSessionTable_ShardForIsStable(t *testing.T) {
	tbl := NewSessionTable(32)
	// Same socket id must always map to the same shard.
	for i := 0; i < 100; i++ {
		id := routing.SocketID(fmt.Sprintf("sock-%d", i))
		first := tbl.shardFor(id)
		for j := 0; j < 5; j++ {
			assert.Same(t, first, tbl.shardFor(id))
		}
	}
}

// TestSessionTable_ConcurrentAccess is designed to be run with -race.
// It exercises Put/Get/Remove/Len/Snapshot from many goroutines against
// overlapping key space to surface any lock discipline violation.
func TestSessionTable_ConcurrentAccess(t *testing.T) {
	tbl := NewSessionTable(64)
	const (
		writers   = 8
		perWriter = 1000
	)

	var wg sync.WaitGroup

	// Writers put and remove overlapping keys.
	for w := 0; w < writers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				id := fmt.Sprintf("w%d-sock-%d", w, i%128)
				tbl.Put(mkSession(t, "u", "d", id, "nodeA"))
				if i%2 == 0 {
					tbl.Remove(routing.SocketID(id))
				}
			}
		}(w)
	}

	// Readers hammer Get/Len/Snapshot concurrently.
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWriter; i++ {
				_ = tbl.Len()
				_, _ = tbl.Get(routing.SocketID(fmt.Sprintf("w0-sock-%d", i%128)))
				if i%50 == 0 {
					_ = tbl.Snapshot()
				}
			}
		}()
	}

	wg.Wait()
	// Len must stay non-negative and bounded by the distinct key space.
	assert.GreaterOrEqual(t, tbl.Len(), 0)
	assert.LessOrEqual(t, tbl.Len(), writers*128)
}

// TestSessionTable_ConcurrentPutSameKey ensures a single key written by
// many goroutines converges to exactly one entry with no data race.
func TestSessionTable_ConcurrentPutSameKey(t *testing.T) {
	tbl := NewSessionTable(16)
	var wg sync.WaitGroup
	for g := 0; g < 32; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			s := mkSession(t, "u", "d", "hot-socket", fmt.Sprintf("node-%d", g))
			tbl.Put(s)
		}(g)
	}
	wg.Wait()
	assert.Equal(t, 1, tbl.Len())
	_, ok := tbl.Get("hot-socket")
	assert.True(t, ok)
}

func TestUpdate_ReplacesOnlyPresentSessions(t *testing.T) {
	tbl := NewSessionTable(4)
	tbl.Put(mkSession(t, "u", "d", "s1", "n"))

	got, ok := tbl.Update("s1", func(cur routing.Session) (routing.Session, bool) {
		return cur.WithEpoch(cur.Epoch + 1), true
	})
	require.True(t, ok)
	assert.Equal(t, routing.Epoch(2), got.Epoch)
	cur, _ := tbl.Get("s1")
	assert.Equal(t, routing.Epoch(2), cur.Epoch)

	_, ok = tbl.Update("s1", func(cur routing.Session) (routing.Session, bool) { return cur.WithEpoch(9), false })
	assert.False(t, ok, "declined")
	cur, _ = tbl.Get("s1")
	assert.Equal(t, routing.Epoch(2), cur.Epoch)

	called := false
	_, ok = tbl.Update("missing", func(cur routing.Session) (routing.Session, bool) { called = true; return cur, true })
	assert.False(t, ok)
	assert.False(t, called, "absent ids are never created")
	assert.Equal(t, 1, tbl.Len())
}

func TestForEachChunk_VisitsAllInBoundedChunks(t *testing.T) {
	tbl := NewSessionTable(8)
	for i := range 1003 {
		tbl.Put(mkSession(t, "u", "d", fmt.Sprintf("s%d", i), "n"))
	}
	seen := map[routing.SocketID]bool{}
	var sizes []int
	tbl.ForEachChunk(100, func(c []routing.Session) bool {
		sizes = append(sizes, len(c))
		for _, s := range c {
			seen[s.SocketID] = true
		}
		return true
	})
	assert.Len(t, seen, 1003)
	for _, n := range sizes[:len(sizes)-1] {
		assert.Equal(t, 100, n, "full chunks across shard boundaries")
	}
	assert.Equal(t, 3, sizes[len(sizes)-1])

	calls := 0
	tbl.ForEachChunk(100, func([]routing.Session) bool { calls++; return false })
	assert.Equal(t, 1, calls, "false stops the walk")
}
