package callstate

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/domain/call"
	cacheredis "socket-gateway-service/internal/infrastructure/cache/redis"
	"socket-gateway-service/internal/infrastructure/config"
)

const (
	claimRoom   = "room-1"
	claimCaller = "caller-device"
	claimMobile = "b-mobile"
	claimWeb    = "b-web"
	claimCallee = "user-b"
)

// newRedisService runs the real Lua script against an in-process Redis.
func newRedisService(t *testing.T) (*Service, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	client, cleanup, err := cacheredis.New(context.Background(), config.RedisConfig{Addr: mr.Addr()})
	require.NoError(t, err)
	t.Cleanup(cleanup)
	return NewServiceWithTTL(client, time.Hour, 30*time.Minute), mr
}

func TestClaimDirectAccept_Rules(t *testing.T) {
	tests := []struct {
		name    string
		members map[string]string
		device  string
		want    call.DirectAcceptClaim
	}{
		{"empty_first_accept", nil, claimMobile, call.DirectAcceptClaimed},
		{"caller_leftover_still_first", map[string]string{claimCaller: "user-a"}, claimMobile, call.DirectAcceptClaimed},
		{"empty_device_skipped", map[string]string{"": claimCallee}, claimMobile, call.DirectAcceptClaimed},
		{"empty_user_skipped", map[string]string{claimWeb: ""}, claimMobile, call.DirectAcceptClaimed},
		{"same_device_retry", map[string]string{claimMobile: claimCallee}, claimMobile, call.DirectAcceptAlreadyThisDevice},
		{"same_device_wins_over_other", map[string]string{claimWeb: claimCallee, claimMobile: claimCallee}, claimMobile, call.DirectAcceptAlreadyThisDevice},
		{"other_device_already_accepted", map[string]string{claimMobile: claimCallee}, claimWeb, call.DirectAcceptAlreadyOtherDevice},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			svc, mr := newRedisService(t)
			key := keys.CallMembers(claimRoom)
			for dev, uid := range tt.members {
				mr.HSet(key, dev, uid)
			}

			got, err := svc.ClaimDirectAccept(context.Background(), claimRoom, claimCaller, tt.device, claimCallee)
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)

			if tt.want == call.DirectAcceptClaimed {
				assert.Equal(t, claimCallee, mr.HGet(key, tt.device))
				assert.Equal(t, 30*time.Minute, mr.TTL(key))
			} else {
				fields, err := mr.HKeys(key)
				require.NoError(t, err)
				assert.Len(t, fields, len(tt.members), "a blocked claim writes nothing")
			}
		})
	}
}

func TestClaimDirectAccept_ConcurrentDevices_ExactlyOneWins(t *testing.T) {
	svc, mr := newRedisService(t)
	const devices = 32

	results := make([]call.DirectAcceptClaim, devices)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range devices {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			claim, err := svc.ClaimDirectAccept(context.Background(), claimRoom, claimCaller, fmt.Sprintf("device-%d", i), claimCallee)
			assert.NoError(t, err)
			results[i] = claim
		}()
	}
	close(start)
	wg.Wait()

	var won int
	for _, r := range results {
		switch r {
		case call.DirectAcceptClaimed:
			won++
		default:
			assert.Equal(t, call.DirectAcceptAlreadyOtherDevice, r)
		}
	}
	assert.Equal(t, 1, won)
	fields, err := mr.HKeys(keys.CallMembers(claimRoom))
	require.NoError(t, err)
	assert.Len(t, fields, 1)
}

func TestClaimDirectAccept_ReleasedClaimCanBeRetaken(t *testing.T) {
	svc, _ := newRedisService(t)
	ctx := context.Background()

	got, err := svc.ClaimDirectAccept(ctx, claimRoom, claimCaller, claimMobile, claimCallee)
	require.NoError(t, err)
	require.Equal(t, call.DirectAcceptClaimed, got)

	require.NoError(t, svc.RemoveCallMember(ctx, claimRoom, claimMobile))

	got, err = svc.ClaimDirectAccept(ctx, claimRoom, claimCaller, claimWeb, claimCallee)
	require.NoError(t, err)
	assert.Equal(t, call.DirectAcceptClaimed, got)
}

type evalCache struct {
	noopCache
	reply int64
	err   error
}

func (c evalCache) Eval(context.Context, string, []string, []any) (int64, error) {
	return c.reply, c.err
}

func TestClaimDirectAccept_TransportErrorAndUnexpectedReply(t *testing.T) {
	_, err := NewServiceWithTTL(evalCache{err: errors.New("redis down")}, 0, 0).
		ClaimDirectAccept(context.Background(), claimRoom, claimCaller, claimMobile, claimCallee)
	require.Error(t, err)

	_, err = NewServiceWithTTL(evalCache{reply: 9}, 0, 0).
		ClaimDirectAccept(context.Background(), claimRoom, claimCaller, claimMobile, claimCallee)
	require.ErrorContains(t, err, "unexpected script reply 9")
}
