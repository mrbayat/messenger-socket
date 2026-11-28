package deferrednoop

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// These stubs are dead-code stand-ins; the only observable contract is
// "never error, never panic" so a wired call site degrades safely. A
// smoke test locks that contract in.

func TestDeferredNoopRoomJoiner_AllMethodsReturnNil(t *testing.T) {
	j := NewDeferredNoopRoomJoiner()
	require.NotNil(t, j)
	ctx := context.Background()

	assert.NoError(t, j.Join(ctx, "sock", "room"))
	assert.NoError(t, j.Leave(ctx, "sock", "room"))
}
