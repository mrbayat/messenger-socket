package devicebootstrap

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
)

// gateCache implements only what StartBootstrap's gate and the reuse
// path touch; any other Cache call panics on the nil embedded interface.
type gateCache struct {
	port.Cache
	allowed    bool
	existsErr  error
	session    []byte
	existsKeys []string
	getKeys    []string
}

func (c *gateCache) Exists(_ context.Context, key string) (bool, error) {
	c.existsKeys = append(c.existsKeys, key)
	return c.allowed, c.existsErr
}

func (c *gateCache) Get(_ context.Context, key string) ([]byte, bool, error) {
	c.getKeys = append(c.getKeys, key)
	return c.session, c.session != nil, nil
}

func newGateService(c *gateCache) *Service {
	return NewServiceWithTTL(c, nil, nil, 0, 0, 0)
}

func TestStartBootstrap_NoAllowKey_RejectsWithoutSession(t *testing.T) {
	c := &gateCache{allowed: false}

	_, err := newGateService(c).StartBootstrap(context.Background(), "user-1", "dev-1")

	require.ErrorIs(t, err, ErrBootstrapNotAllowed)
	assert.Equal(t, []string{keys.BootstrapAllow("dev-1")}, c.existsKeys)
	assert.Empty(t, c.getKeys, "no session read/create without permission")
}

func TestStartBootstrap_ExistsError_IsInfraError(t *testing.T) {
	boom := errors.New("redis down")
	c := &gateCache{existsErr: boom}

	_, err := newGateService(c).StartBootstrap(context.Background(), "user-1", "dev-1")

	require.ErrorIs(t, err, boom)
	assert.NotErrorIs(t, err, ErrBootstrapNotAllowed)
	assert.Empty(t, c.getKeys)
}

func TestStartBootstrap_Allowed_ResolvesSession(t *testing.T) {
	existing := Session{SessionID: "sess-1", DeviceID: "dev-1", UserID: "user-1", Status: StatusPending}
	blob, err := json.Marshal(existing)
	require.NoError(t, err)
	c := &gateCache{allowed: true, session: blob}

	got, err := newGateService(c).StartBootstrap(context.Background(), "user-1", "dev-1")

	require.NoError(t, err)
	assert.Equal(t, existing, got)
	assert.Equal(t, []string{keys.BootstrapSession("dev-1")}, c.getKeys)
}
