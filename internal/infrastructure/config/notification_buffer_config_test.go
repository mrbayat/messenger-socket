package config

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestNotificationBufferConfig_Validate(t *testing.T) {
	cfg := NotificationBufferConfig{Size: 100, FlushIntervalMs: 200, ShutdownTimeoutSec: 5}
	require.NoError(t, cfg.Validate())
	require.Equal(t, 200*time.Millisecond, cfg.FlushInterval())
	require.Equal(t, 5*time.Second, cfg.ShutdownTimeout())

	require.Error(t, NotificationBufferConfig{Size: 0, FlushIntervalMs: 200, ShutdownTimeoutSec: 5}.Validate())
	require.Error(t, NotificationBufferConfig{Size: 1, FlushIntervalMs: 0, ShutdownTimeoutSec: 5}.Validate())
	require.Error(t, NotificationBufferConfig{Size: 1, FlushIntervalMs: 1, ShutdownTimeoutSec: 0}.Validate())
}
