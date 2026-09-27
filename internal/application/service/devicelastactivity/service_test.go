package devicelastactivity

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
)

type stubCache struct {
	gotKeys []string
	vals    map[string][]byte
	err     error
}

func (c *stubCache) GetMany(_ context.Context, ks []string) (map[string][]byte, error) {
	c.gotKeys = append([]string(nil), ks...)
	if c.err != nil {
		return nil, c.err
	}
	return c.vals, nil
}

func TestGetLastActivities_EmptyInput_NoIO(t *testing.T) {
	cache := &stubCache{vals: map[string][]byte{"should-not-read": []byte("1")}}
	svc := &Service{cache: cache}
	got, err := svc.GetLastActivities(context.Background(), nil)
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Nil(t, cache.gotKeys)
}

func TestGetLastActivities_SkipsEmptyIDs(t *testing.T) {
	cache := &stubCache{vals: map[string][]byte{}}
	svc := &Service{cache: cache}

	got, err := svc.GetLastActivities(context.Background(), []string{"", ""})
	require.NoError(t, err)
	assert.Empty(t, got)
	assert.Nil(t, cache.gotKeys)
}

func TestGetLastActivities_PipelineGetManyAndNilsMissing(t *testing.T) {
	hit := keys.PresenceLastActivity("d1")
	cache := &stubCache{
		vals: map[string][]byte{
			hit: []byte("1710000000000"),
		},
	}
	svc := &Service{cache: cache}

	got, err := svc.GetLastActivities(context.Background(), []string{"d1", "d2", "d1", ""})
	require.NoError(t, err)

	assert.Equal(t, []string{hit, keys.PresenceLastActivity("d2")}, cache.gotKeys)
	require.Contains(t, got, "d1")
	require.NotNil(t, got["d1"])
	assert.Equal(t, int64(1710000000000), *got["d1"])
	require.Contains(t, got, "d2")
	assert.Nil(t, got["d2"])
	assert.NotContains(t, got, "")
}

func TestGetLastActivities_MalformedValueIsNil(t *testing.T) {
	cache := &stubCache{
		vals: map[string][]byte{
			keys.PresenceLastActivity("d1"): []byte("not-a-ts"),
		},
	}
	svc := &Service{cache: cache}

	got, err := svc.GetLastActivities(context.Background(), []string{"d1"})
	require.NoError(t, err)
	require.Contains(t, got, "d1")
	assert.Nil(t, got["d1"])
}

func TestGetLastActivities_CacheErrorPropagates(t *testing.T) {
	cache := &stubCache{err: errors.New("redis down")}
	svc := &Service{cache: cache}

	got, err := svc.GetLastActivities(context.Background(), []string{"d1"})
	require.Error(t, err)
	assert.Nil(t, got)
}
