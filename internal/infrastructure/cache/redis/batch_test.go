package redis

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/port"
)

// tripCounter counts round trips: one per command or pipeline, ignoring
// the HELLO / CLIENT SETINFO handshake go-redis sends on dial.
type tripCounter struct{ n atomic.Int64 }

func (h *tripCounter) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *tripCounter) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		if cmd.Name() != "hello" && cmd.Name() != "client" {
			h.n.Add(1)
		}
		return next(ctx, cmd)
	}
}
func (h *tripCounter) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		if len(cmds) > 0 && cmds[0].Name() != "hello" && cmds[0].Name() != "client" {
			h.n.Add(1)
		}
		return next(ctx, cmds)
	}
}

func newMiniClient(t *testing.T) (*miniredis.Miniredis, *Client, *tripCounter) {
	t.Helper()
	mr := miniredis.RunT(t)
	inner := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = inner.Close() })
	hook := &tripCounter{}
	inner.AddHook(hook)
	return mr, Wrap(inner), hook
}

func TestMGet_PositionalAcrossChunksInOneRoundTrip(t *testing.T) {
	for _, n := range []int{1, mgetChunk, mgetChunk + 1, 3*mgetChunk + 7} {
		mr, c, hook := newMiniClient(t)
		keys := make([]string, n)
		for i := range keys {
			keys[i] = "k" + strconv.Itoa(i)
			if i%3 != 0 {
				require.NoError(t, mr.Set(keys[i], "v"+strconv.Itoa(i)))
			}
		}

		out, err := c.MGet(context.Background(), keys)
		require.NoError(t, err)
		require.Len(t, out, n)
		for i, v := range out {
			if i%3 == 0 {
				require.Nil(t, v, "n=%d i=%d", n, i)
			} else {
				require.Equal(t, "v"+strconv.Itoa(i), string(v), "n=%d i=%d", n, i)
			}
		}
		require.EqualValues(t, 1, hook.n.Load(), "n=%d", n)
	}
}

func TestEvalBatch_PositionalResultsUsingCachedScript(t *testing.T) {
	mr, c, hook := newMiniClient(t)
	require.NoError(t, mr.Set("present", "x"))
	const script = `if redis.call('GET', KEYS[1]) then return tonumber(ARGV[1]) end return nil`
	calls := []port.EvalCall{
		{Keys: []string{"present"}, Args: []any{"7"}},
		{Keys: []string{"missing"}, Args: []any{"8"}},
		{Keys: []string{"present"}, Args: []any{"9"}},
	}
	want := []port.EvalResult{{Value: 7}, {Value: 0}, {Value: 9}}

	out, err := c.EvalBatch(context.Background(), script, calls)
	require.NoError(t, err)
	require.Equal(t, want, out)
	require.EqualValues(t, 2, hook.n.Load(), "EVALSHA got NOSCRIPT; one EVAL pipeline loaded it")

	out, err = c.EvalBatch(context.Background(), script, calls)
	require.NoError(t, err)
	require.Equal(t, want, out)
	require.EqualValues(t, 3, hook.n.Load(), "cached: one EVALSHA pipeline")

	out, err = c.EvalBatch(context.Background(), script, nil)
	require.NoError(t, err)
	require.Nil(t, out)
	require.EqualValues(t, 3, hook.n.Load(), "empty batch does no I/O")
}

func TestEvalBatch_NoScriptRetryRunsEachCallExactlyOnce(t *testing.T) {
	mr, c, _ := newMiniClient(t)
	const script = `redis.call('INCR', KEYS[1]) return 1`
	calls := make([]port.EvalCall, 5)
	for i := range calls {
		calls[i] = port.EvalCall{Keys: []string{"counter"}}
	}
	ctx := context.Background()

	_, err := c.EvalBatch(ctx, script, calls) // NOSCRIPT, then EVAL
	require.NoError(t, err)
	require.NoError(t, c.inner.ScriptFlush(ctx).Err())
	_, err = c.EvalBatch(ctx, script, calls) // NOSCRIPT again after a flush
	require.NoError(t, err)
	_, err = c.EvalBatch(ctx, script, calls) // cached
	require.NoError(t, err)

	v, err := mr.Get("counter")
	require.NoError(t, err)
	require.Equal(t, "15", v, "a NOSCRIPT reply means the call never ran, so it is retried once")
}

func TestClose_ConcurrentWithCommands(t *testing.T) {
	_, c, _ := newMiniClient(t)
	ctx := context.Background()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for j := 0; j < 200; j++ {
				_, _, err := c.Get(ctx, "k")
				if err != nil {
					assert.ErrorIs(t, err, ErrClientClosed)
				}
				_, _ = c.MGet(ctx, []string{"a", "b"})
			}
		}()
	}
	close(start)
	require.NoError(t, c.Close())
	wg.Wait()

	require.NoError(t, c.Close(), "idempotent")
	_, _, err := c.Get(ctx, "k")
	require.ErrorIs(t, err, ErrClientClosed)
	_, err = c.EvalBatch(ctx, "return 1", []port.EvalCall{{}})
	require.ErrorIs(t, err, ErrClientClosed)
}

func TestEvalBatch_PerCallErrorsAreNotRetriedOrHidden(t *testing.T) {
	mr, c, _ := newMiniClient(t)
	const script = `redis.call('INCR', KEYS[1]) if ARGV[1] == 'bad' then return redis.error_reply('nope') end return 1`
	calls := []port.EvalCall{
		{Keys: []string{"n"}, Args: []any{"ok"}}, {Keys: []string{"n"}, Args: []any{"bad"}}, {Keys: []string{"n"}, Args: []any{"ok"}},
	}

	out, err := c.EvalBatch(context.Background(), script, calls)
	require.NoError(t, err)
	require.Len(t, out, 3)
	require.Equal(t, port.EvalResult{Value: 1}, out[0])
	require.ErrorContains(t, out[1].Err, "nope")
	require.Equal(t, port.EvalResult{Value: 1}, out[2])
	v, err := mr.Get("n")
	require.NoError(t, err)
	require.Equal(t, "3", v, "the failed call was not re-run")
}
