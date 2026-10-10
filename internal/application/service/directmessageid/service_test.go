package directmessageid

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/config"
	uuidinfra "socket-gateway-service/internal/infrastructure/uuid"
)

const (
	sender   = "sender-1"
	clientID = "client-msg-1"
	freshID  = "01900000-0000-7000-8000-00000000000f"
	storedID = "01900000-0000-7000-8000-000000000001"
)

var fixedNow = time.UnixMilli(1_760_000_000_000)

type fixedIDs string

func (f fixedIDs) NewMessageID() string { return string(f) }

type setNXCall struct {
	key   string
	value string
	ttl   time.Duration
}

// fakeCache overrides only SetNX and Get. The embedded nil port.Cache
// makes any other call panic, on purpose.
type fakeCache struct {
	port.Cache

	created  bool
	setNXErr error
	value    []byte
	found    bool
	getErr   error

	setNXCalls []setNXCall
	getCalls   []string
}

func (f *fakeCache) SetNX(_ context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	f.setNXCalls = append(f.setNXCalls, setNXCall{key: key, value: string(value), ttl: ttl})
	return f.created, f.setNXErr
}

func (f *fakeCache) Get(_ context.Context, key string) ([]byte, bool, error) {
	f.getCalls = append(f.getCalls, key)
	return f.value, f.found, f.getErr
}

// testTTL differs from the yaml value so the tests see the configured
// ttl, not a default.
const testTTL = 3 * time.Hour

func newFakeService(c *fakeCache) *Service {
	s := NewService(c, fixedIDs(freshID), testTTL)
	s.now = func() time.Time { return fixedNow }
	return s
}

var fresh = Assigned{MessageID: freshID, TimestampMs: fixedNow.UnixMilli()}

func TestAssign_FirstSend(t *testing.T) {
	c := &fakeCache{created: true}
	got := newFakeService(c).Assign(context.Background(), sender, clientID)

	assert.Equal(t, fresh, got)
	require.Len(t, c.setNXCalls, 1)
	assert.Equal(t, setNXCall{
		key:   keys.DirectMessageID(sender, clientID),
		value: freshID + ":1760000000000",
		ttl:   testTTL,
	}, c.setNXCalls[0])
	assert.Empty(t, c.getCalls)
}

func TestAssign_Resend(t *testing.T) {
	c := &fakeCache{created: false, found: true, value: []byte(storedID + ":1700000000000")}
	got := newFakeService(c).Assign(context.Background(), sender, clientID)

	assert.Equal(t, Assigned{MessageID: storedID, TimestampMs: 1_700_000_000_000, Reused: true}, got)
	assert.Equal(t, []string{keys.DirectMessageID(sender, clientID)}, c.getCalls)
}

func TestAssign_SetNXError(t *testing.T) {
	c := &fakeCache{setNXErr: errors.New("redis down")}
	got := newFakeService(c).Assign(context.Background(), sender, clientID)

	assert.Equal(t, fresh, got)
	assert.Empty(t, c.getCalls)
}

func TestAssign_GetFailure(t *testing.T) {
	cases := map[string]*fakeCache{
		"error":     {getErr: errors.New("redis down")},
		"not found": {found: false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, fresh, newFakeService(c).Assign(context.Background(), sender, clientID))
		})
	}
}

// A malformed value falls back to a fresh id and is left alone: the
// fake panics on Set or Delete.
func TestAssign_MalformedStoredValue(t *testing.T) {
	cases := map[string]string{
		"no separator":  storedID,
		"invalid id":    "not-a-uuid:1700000000000",
		"non-v7 id":     "6ba7b810-9dad-11d1-80b4-00c04fd430c8:1700000000000",
		"zero ts":       storedID + ":0",
		"negative ts":   storedID + ":-5",
		"non-numeric":   storedID + ":abc",
		"empty ts":      storedID + ":",
		"empty value":   "",
		"trailing junk": storedID + ":17x",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			c := &fakeCache{found: true, value: []byte(raw)}
			assert.Equal(t, fresh, newFakeService(c).Assign(context.Background(), sender, clientID))
		})
	}
}

func newRedisService(t *testing.T) (*Service, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client, cleanup, err := cacheredis.New(context.Background(), config.RedisConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return NewService(client, uuidinfra.NewV7Generator(), testTTL), mr
}

func TestRedis_ResendGetsSameIdentity(t *testing.T) {
	s, _ := newRedisService(t)
	ctx := context.Background()

	first := s.Assign(ctx, sender, clientID)
	time.Sleep(2 * time.Millisecond)
	second := s.Assign(ctx, sender, clientID)

	assert.False(t, first.Reused)
	assert.True(t, second.Reused)
	assert.Equal(t, first.MessageID, second.MessageID)
	assert.Equal(t, first.TimestampMs, second.TimestampMs)
}

func TestRedis_SendersAreSeparate(t *testing.T) {
	s, _ := newRedisService(t)
	ctx := context.Background()

	a := s.Assign(ctx, "sender-a", clientID)
	b := s.Assign(ctx, "sender-b", clientID)

	assert.NotEqual(t, a.MessageID, b.MessageID)
	assert.False(t, b.Reused)
}

func TestRedis_TTL(t *testing.T) {
	s, mr := newRedisService(t)
	s.Assign(context.Background(), sender, clientID)

	assert.Equal(t, testTTL, mr.TTL(keys.DirectMessageID(sender, clientID)))
}

func TestRedis_ExpiryGivesFreshID(t *testing.T) {
	s, mr := newRedisService(t)
	ctx := context.Background()

	first := s.Assign(ctx, sender, clientID)
	mr.FastForward(testTTL + time.Second)
	after := s.Assign(ctx, sender, clientID)

	assert.NotEqual(t, first.MessageID, after.MessageID)
	assert.False(t, after.Reused)
}

func TestRedis_ConcurrentSendsShareOneID(t *testing.T) {
	s, _ := newRedisService(t)
	const n = 50

	got := make([]Assigned, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			got[i] = s.Assign(context.Background(), sender, clientID)
		}()
	}
	close(start)
	wg.Wait()

	reused := 0
	for _, a := range got {
		assert.Equal(t, got[0].MessageID, a.MessageID)
		assert.Equal(t, got[0].TimestampMs, a.TimestampMs)
		if a.Reused {
			reused++
		}
	}
	assert.Equal(t, n-1, reused, "exactly one send claims the key")
}
