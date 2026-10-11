package callstate

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/call"
)

// noopCache implements port.Cache with zero-value returns. Tests embed
// it and override only the methods they exercise.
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
func (noopCache) EvalBatch(context.Context, string, []port.EvalCall) ([]port.EvalResult, error) {
	return nil, nil
}
func (noopCache) Exists(context.Context, string) (bool, error) { return false, nil }
func (noopCache) SetNX(context.Context, string, []byte, time.Duration) (bool, error) {
	return false, nil
}

// fakeCache captures the writes/reads the callstate service issues.
type setCall struct {
	key   string
	value []byte
	ttl   time.Duration
}

type hsetCall struct {
	key, field, value string
	ttl               time.Duration
}

type fakeCache struct {
	noopCache

	// Get behaviour.
	getValue []byte
	getFound bool
	getErr   error

	// HExists behaviour.
	hexists    bool
	hexistsErr error

	// HGetAll behaviour.
	hgetall    map[string]string
	hgetallErr error

	setErr  error
	hsetErr error
	hdelErr error

	sets    []setCall
	hsets   []hsetCall
	hdels   []string
	getKeys []string
	hexKeys []string
}

func (c *fakeCache) Set(_ context.Context, key string, value []byte, ttl time.Duration) error {
	c.sets = append(c.sets, setCall{key, value, ttl})
	return c.setErr
}

func (c *fakeCache) Get(_ context.Context, key string) ([]byte, bool, error) {
	c.getKeys = append(c.getKeys, key)
	return c.getValue, c.getFound, c.getErr
}

func (c *fakeCache) HExists(_ context.Context, key, field string) (bool, error) {
	c.hexKeys = append(c.hexKeys, key)
	return c.hexists, c.hexistsErr
}

func (c *fakeCache) HSetWithExpire(_ context.Context, key, field, value string, ttl time.Duration) error {
	c.hsets = append(c.hsets, hsetCall{key, field, value, ttl})
	return c.hsetErr
}

func (c *fakeCache) HDel(_ context.Context, key string, fields ...string) error {
	c.hdels = append(c.hdels, fields...)
	return c.hdelErr
}

func (c *fakeCache) HGetAll(_ context.Context, key string) (map[string]string, error) {
	return c.hgetall, c.hgetallErr
}

func sampleCall() call.CallSignalingData {
	return call.CallSignalingData{
		CallerID:       "caller-1",
		CallerDeviceID: "cd-1",
		CalleeID:       "callee-1",
		CallType:       call.CallTypeVoice,
		ChatType:       call.ChatTypeDirect,
		Status:         call.CallStatusPending,
	}
}

func TestCreateCall_PersistsJSONWithTTL(t *testing.T) {
	c := &fakeCache{}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	require.NoError(t, svc.CreateCall(context.Background(), "room-1", sampleCall()))

	require.Len(t, c.sets, 1)
	assert.Equal(t, keys.CallRoom("room-1"), c.sets[0].key)
	assert.Equal(t, DefaultCallTTL, c.sets[0].ttl)

	var got call.CallSignalingData
	require.NoError(t, json.Unmarshal(c.sets[0].value, &got))
	assert.Equal(t, sampleCall(), got)
}

func TestCreateCall_SetErrorWrapped(t *testing.T) {
	c := &fakeCache{setErr: errors.New("redis down")}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	err := svc.CreateCall(context.Background(), "room-1", sampleCall())
	assert.Error(t, err)
}

func TestGetCall_Hit(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	got, found, err := svc.GetCall(context.Background(), "room-1")
	require.NoError(t, err)
	assert.True(t, found)
	assert.Equal(t, sampleCall(), got)
	assert.Equal(t, []string{keys.CallRoom("room-1")}, c.getKeys)
}

func TestGetCall_Miss(t *testing.T) {
	c := &fakeCache{getFound: false}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, found, err := svc.GetCall(context.Background(), "room-1")
	require.NoError(t, err)
	assert.False(t, found)
}

func TestGetCall_CorruptTreatedAsMiss(t *testing.T) {
	c := &fakeCache{getValue: []byte("{not json"), getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, found, err := svc.GetCall(context.Background(), "room-1")
	require.NoError(t, err, "corrupt entry is swallowed, not surfaced")
	assert.False(t, found)
}

func TestGetCall_BackendErrorWrapped(t *testing.T) {
	c := &fakeCache{getErr: errors.New("redis down")}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, _, err := svc.GetCall(context.Background(), "room-1")
	assert.Error(t, err)
}

func TestRequireCall_MissReturnsNotFound(t *testing.T) {
	c := &fakeCache{getFound: false}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, err := svc.RequireCall(context.Background(), "room-1")
	assert.ErrorIs(t, err, call.ErrCallNotFound)
}

func TestRequireCall_Hit(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	got, err := svc.RequireCall(context.Background(), "room-1")
	require.NoError(t, err)
	assert.Equal(t, sampleCall(), got)
}

func TestRequireCallMember_NotMember(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true, hexists: false}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, err := svc.RequireCallMember(context.Background(), "room-1", "dev-1")
	assert.ErrorIs(t, err, call.ErrNotCallMember)
	assert.Equal(t, []string{keys.CallMembers("room-1")}, c.hexKeys)
}

func TestRequireCallMember_Member(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true, hexists: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	got, err := svc.RequireCallMember(context.Background(), "room-1", "dev-1")
	require.NoError(t, err)
	assert.Equal(t, sampleCall(), got)
}

func TestRequireCallMember_RoomMissing(t *testing.T) {
	c := &fakeCache{getFound: false}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, err := svc.RequireCallMember(context.Background(), "room-1", "dev-1")
	assert.ErrorIs(t, err, call.ErrCallNotFound)
	assert.Empty(t, c.hexKeys, "membership check skipped when the room is absent")
}

func TestUpdateCallStatus_RewritesOnlyStatusWithTTL(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	require.NoError(t, svc.UpdateCallStatus(context.Background(), "room-1", call.CallStatusEnded))

	require.Len(t, c.sets, 1)
	assert.Equal(t, keys.CallRoom("room-1"), c.sets[0].key)
	assert.Equal(t, DefaultCallTTL, c.sets[0].ttl)

	var got call.CallSignalingData
	require.NoError(t, json.Unmarshal(c.sets[0].value, &got))

	want := sampleCall()
	want.Status = call.CallStatusEnded
	assert.Equal(t, want, got, "only Status changes; every other field survives")
}

func TestUpdateCallStatus_SameStatusIsNoop(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	require.NoError(t, svc.UpdateCallStatus(context.Background(), "room-1", call.CallStatusPending))
	assert.Empty(t, c.sets, "no write when the call already has that status")
}

func TestUpdateCallStatus_MissReturnsNotFound(t *testing.T) {
	c := &fakeCache{getFound: false}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	err := svc.UpdateCallStatus(context.Background(), "room-1", call.CallStatusEnded)
	assert.ErrorIs(t, err, call.ErrCallNotFound)
	assert.Empty(t, c.sets, "a missing room is never resurrected by an update")
}

func TestUpdateCallStatus_InvalidStatusRejectedBeforeRead(t *testing.T) {
	c := &fakeCache{getValue: []byte("{}"), getFound: true}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	err := svc.UpdateCallStatus(context.Background(), "room-1", call.CallStatus("bogus"))
	assert.Error(t, err)
	assert.NotErrorIs(t, err, call.ErrCallNotFound)
	assert.Empty(t, c.getKeys, "the enum guard short-circuits before any I/O")
	assert.Empty(t, c.sets)
}

func TestUpdateCallStatus_SetErrorWrapped(t *testing.T) {
	raw, _ := json.Marshal(sampleCall())
	c := &fakeCache{getValue: raw, getFound: true, setErr: errors.New("redis down")}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	assert.Error(t, svc.UpdateCallStatus(context.Background(), "room-1", call.CallStatusEnded))
}

func TestAddCallMember_WritesFieldWithTTL(t *testing.T) {
	c := &fakeCache{}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	require.NoError(t, svc.AddCallMember(context.Background(), "room-1", "dev-1", "user-1"))

	require.Len(t, c.hsets, 1)
	assert.Equal(t, hsetCall{keys.CallMembers("room-1"), "dev-1", "user-1", CallMembersTTL}, c.hsets[0])
}

func TestRemoveCallMember_DeletesField(t *testing.T) {
	c := &fakeCache{}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	require.NoError(t, svc.RemoveCallMember(context.Background(), "room-1", "dev-1"))
	assert.Equal(t, []string{"dev-1"}, c.hdels)
}

func TestListCallMembers_MapsAndFiltersExclusion(t *testing.T) {
	c := &fakeCache{hgetall: map[string]string{
		"dev-1": "user-1",
		"dev-2": "user-2",
		"":      "user-x", // corrupt field skipped
		"dev-3": "",       // corrupt value skipped
	}}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)

	out, err := svc.ListCallMembers(context.Background(), "room-1", "dev-2")
	require.NoError(t, err)
	assert.ElementsMatch(t, []call.CallMember{{UserID: "user-1", DeviceID: "dev-1"}}, out)
}

func TestListCallMembers_ErrorWrapped(t *testing.T) {
	c := &fakeCache{hgetallErr: errors.New("redis down")}
	svc := NewServiceWithTTL(c, DefaultCallTTL, CallMembersTTL)
	_, err := svc.ListCallMembers(context.Background(), "room-1", "")
	assert.Error(t, err)
}
