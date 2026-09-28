package socketsession

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStore_SetGet(t *testing.T) {
	s := NewSocketSessionStore()
	sess := UserSessionData{UserID: "u1", DeviceID: "d1"}
	s.Set("sock1", sess)

	got, ok := s.Get("sock1")
	require.True(t, ok)
	assert.Equal(t, sess, got)
}

func TestStore_GetMissing(t *testing.T) {
	s := NewSocketSessionStore()
	got, ok := s.Get("nope")
	assert.False(t, ok)
	assert.Equal(t, UserSessionData{}, got)
}

func TestStore_SetEmptySocketIDDropped(t *testing.T) {
	s := NewSocketSessionStore()
	s.Set("", UserSessionData{UserID: "u1"})
	_, ok := s.Get("")
	assert.False(t, ok, "empty socket id must be silently dropped")
}

func TestStore_Delete(t *testing.T) {
	s := NewSocketSessionStore()
	s.Set("sock1", UserSessionData{UserID: "u1"})
	s.Delete("sock1")
	_, ok := s.Get("sock1")
	assert.False(t, ok)
}

func TestStore_DeleteMissingIsNoop(t *testing.T) {
	s := NewSocketSessionStore()
	assert.NotPanics(t, func() { s.Delete("never-existed") })
}

func TestStore_GetReturnsValueCopy(t *testing.T) {
	s := NewSocketSessionStore()
	s.Set("sock1", UserSessionData{UserID: "u1", DisplayName: "orig"})

	got, _ := s.Get("sock1")
	got.DisplayName = "mutated" // mutate the copy

	again, _ := s.Get("sock1")
	assert.Equal(t, "orig", again.DisplayName, "stored value must be unaffected by caller mutation")
}

func TestStore_UpdateTokenExpireTime(t *testing.T) {
	s := NewSocketSessionStore()
	expiry := time.Unix(2_000_000_000, 0)
	s.Set("sock1", UserSessionData{UserID: "u1", TokenExpireTime: time.Unix(1, 0)})

	ok := s.UpdateTokenExpireTime("sock1", expiry)
	assert.True(t, ok)

	got, _ := s.Get("sock1")
	assert.Equal(t, expiry, got.TokenExpireTime)
	assert.Equal(t, "u1", got.UserID, "other fields preserved")
}

func TestStore_UpdateTokenExpireTimeMissingReturnsFalse(t *testing.T) {
	s := NewSocketSessionStore()
	ok := s.UpdateTokenExpireTime("ghost", time.Now())
	assert.False(t, ok, "must not resurrect a missing session")
	_, exists := s.Get("ghost")
	assert.False(t, exists, "no entry created for a missing socket")
}

func TestStore_SetActive(t *testing.T) {
	s := NewSocketSessionStore()
	s.Set("sock1", UserSessionData{UserID: "u1", Active: false})

	changed, found := s.SetActive("sock1", true)
	assert.True(t, found)
	assert.True(t, changed)

	got, _ := s.Get("sock1")
	assert.True(t, got.Active)
	assert.Equal(t, "u1", got.UserID, "other fields preserved")

	changed, found = s.SetActive("sock1", true)
	assert.True(t, found)
	assert.False(t, changed, "idempotent set must report unchanged")
}

func TestStore_SetActiveMissingReturnsNotFound(t *testing.T) {
	s := NewSocketSessionStore()
	changed, found := s.SetActive("ghost", true)
	assert.False(t, found)
	assert.False(t, changed)
	_, exists := s.Get("ghost")
	assert.False(t, exists, "must not resurrect a missing session")
}

func TestStore_ConcurrentAccess(t *testing.T) {
	s := NewSocketSessionStore()
	const n = 500
	var wg sync.WaitGroup
	wg.Add(n * 2)
	for i := 0; i < n; i++ {
		id := strconv.Itoa(i)
		go func() {
			defer wg.Done()
			s.Set(id, UserSessionData{UserID: id})
		}()
		go func() {
			defer wg.Done()
			_, _ = s.Get(id)
		}()
	}
	wg.Wait()

	for i := 0; i < n; i++ {
		got, ok := s.Get(strconv.Itoa(i))
		require.True(t, ok)
		assert.Equal(t, strconv.Itoa(i), got.UserID)
	}
}
