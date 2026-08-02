package messageacktracker

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/chat/directmessage"
)

// noopCache implements port.Cache with zero-value returns. Tests embed it and
// override only the method(s) they exercise.
type noopCache struct{}

func (noopCache) HealthCheck(context.Context) error                           { return nil }
func (noopCache) Close() error                                                { return nil }
func (noopCache) Get(context.Context, string) ([]byte, bool, error)           { return nil, false, nil }
func (noopCache) Set(context.Context, string, []byte, time.Duration) error    { return nil }
func (noopCache) Delete(context.Context, string) error                        { return nil }
func (noopCache) Expire(context.Context, string, time.Duration) (bool, error) { return false, nil }
func (noopCache) IncrBatch(context.Context, []string) error                   { return nil }
func (noopCache) Incr(context.Context, string) (int64, error)                 { return 0, nil }
func (noopCache) IncrBatchValues(context.Context, []string) ([]int64, error)  { return nil, nil }
func (noopCache) SetCardinality(context.Context, string) (int64, error)       { return 0, nil }
func (noopCache) SetCardinalityMany(context.Context, []string) (map[string]int64, error) {
	return nil, nil
}
func (noopCache) GetMany(context.Context, []string) (map[string][]byte, error) { return nil, nil }
func (noopCache) SMembers(context.Context, string) ([]string, error)           { return nil, nil }
func (noopCache) SMembersBatch(context.Context, []string) ([][]string, error)  { return nil, nil }
func (noopCache) MGet(context.Context, []string) ([][]byte, error)             { return nil, nil }
func (noopCache) HGetAll(context.Context, string) (map[string]string, error)   { return nil, nil }
func (noopCache) HSetWithExpire(context.Context, string, string, string, time.Duration) error {
	return nil
}
func (noopCache) HDel(context.Context, string, ...string) error         { return nil }
func (noopCache) HExists(context.Context, string, string) (bool, error) { return false, nil }
func (noopCache) SIsMember(context.Context, string, string) (bool, error) {
	return false, nil
}
func (noopCache) SAddWithExpireBatch(context.Context, []port.SAddItem, time.Duration) error {
	return nil
}
func (noopCache) SAdd(context.Context, string, ...string) error              { return nil }
func (noopCache) SRem(context.Context, string, ...string) error              { return nil }
func (noopCache) ExpireBatch(context.Context, []string, time.Duration) error { return nil }
func (noopCache) Eval(context.Context, string, []string, []any) (int64, error) {
	return 0, nil
}
func (noopCache) EvalInt64s(context.Context, string, []string, []any) ([]int64, error) {
	return nil, nil
}
func (noopCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (noopCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

// evalCache captures EvalInt64s inputs and returns configured flags/error.
type evalCache struct {
	noopCache
	gotScript string
	gotKeys   []string
	gotArgs   []any
	flags     []int64
	err       error
}

func (c *evalCache) EvalInt64s(_ context.Context, script string, ks []string, args []any) ([]int64, error) {
	c.gotScript = script
	c.gotKeys = ks
	c.gotArgs = args
	return c.flags, c.err
}

func TestMarkFirst_EmptyIdentifiers(t *testing.T) {
	c := &evalCache{}
	svc := NewService(c)
	_, err := svc.MarkFirst(context.Background(), directmessage.AckTypeDelivered, "", "m", "u")
	assert.Error(t, err)
	assert.Empty(t, c.gotKeys, "no cache call on empty identifiers")
}

func TestMarkFirst_FirstAck(t *testing.T) {
	c := &evalCache{flags: []int64{1}}
	svc := NewService(c)

	first, err := svc.MarkFirst(context.Background(), directmessage.AckTypeDelivered, "c1", "m1", "u1")
	require.NoError(t, err)
	assert.True(t, first)

	// Routed through the shared per-(ackType,chat,user) hash key.
	assert.Equal(t, []string{keys.MessageAckHash(directmessage.AckTypeDelivered, "c1", "u1")}, c.gotKeys)
	// ARGV[1] is the TTL in seconds; ARGV[2] is the messageId.
	require.Len(t, c.gotArgs, 2)
	assert.Equal(t, "m1", c.gotArgs[1])
}

func TestMarkFirst_DuplicateAck(t *testing.T) {
	c := &evalCache{flags: []int64{0}}
	svc := NewService(c)
	first, err := svc.MarkFirst(context.Background(), directmessage.AckTypeDelivered, "c1", "m1", "u1")
	require.NoError(t, err)
	assert.False(t, first)
}

func TestMarkFirst_EvalError(t *testing.T) {
	c := &evalCache{err: errors.New("redis down")}
	svc := NewService(c)
	_, err := svc.MarkFirst(context.Background(), directmessage.AckTypeDelivered, "c1", "m1", "u1")
	assert.Error(t, err)
}

func TestMarkFirstBatch_EmptyMessageIDsIsNoop(t *testing.T) {
	c := &evalCache{}
	svc := NewService(c)
	mask, err := svc.MarkFirstBatch(context.Background(), directmessage.AckTypeDelivered, "c1", "u1", nil)
	require.NoError(t, err)
	assert.Nil(t, mask)
	assert.Empty(t, c.gotKeys, "no cache round-trip for an empty batch")
}

func TestMarkFirstBatch_EmptyChatOrUser(t *testing.T) {
	c := &evalCache{}
	svc := NewService(c)
	_, err := svc.MarkFirstBatch(context.Background(), directmessage.AckTypeDelivered, "", "u1", []string{"m1"})
	assert.Error(t, err)
	_, err = svc.MarkFirstBatch(context.Background(), directmessage.AckTypeDelivered, "c1", "", []string{"m1"})
	assert.Error(t, err)
}

func TestMarkFirstBatch_MaskAlignment(t *testing.T) {
	c := &evalCache{flags: []int64{1, 0, 1}}
	svc := NewService(c)

	mask, err := svc.MarkFirstBatch(context.Background(), directmessage.AckTypeSeen, "c1", "u1", []string{"a", "b", "c"})
	require.NoError(t, err)
	assert.Equal(t, []bool{true, false, true}, mask)

	// TTL + 3 message ids, order preserved.
	require.Len(t, c.gotArgs, 4)
	assert.Equal(t, []any{c.gotArgs[0], "a", "b", "c"}, c.gotArgs)
}

func TestMarkFirstBatch_FlagCountMismatch(t *testing.T) {
	c := &evalCache{flags: []int64{1}} // only one flag for two ids
	svc := NewService(c)
	_, err := svc.MarkFirstBatch(context.Background(), directmessage.AckTypeDelivered, "c1", "u1", []string{"a", "b"})
	assert.Error(t, err)
}

func TestMarkFirstBatch_EvalError(t *testing.T) {
	c := &evalCache{err: errors.New("redis down")}
	svc := NewService(c)
	_, err := svc.MarkFirstBatch(context.Background(), directmessage.AckTypeDelivered, "c1", "u1", []string{"a"})
	assert.Error(t, err)
}
