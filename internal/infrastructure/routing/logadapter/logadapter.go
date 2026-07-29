// Package logadapter adapts log/slog to the routing Logger port,
// keeping the application ring free of a direct slog dependency on
// every call site that only needs the narrow port.
package logadapter

import (
	"log/slog"

	"socket-gateway-service/internal/application/routing/port"
)

// Logger implements port.Logger over slog.
type Logger struct{}

// New returns the adapter.
func New() Logger { return Logger{} }

func (Logger) Info(msg string, kv ...any)  { slog.Info(msg, kv...) }
func (Logger) Warn(msg string, kv ...any)  { slog.Warn(msg, kv...) }
func (Logger) Error(msg string, kv ...any) { slog.Error(msg, kv...) }

var _ port.Logger = Logger{}
