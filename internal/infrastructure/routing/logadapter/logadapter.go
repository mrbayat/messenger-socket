// Package logadapter adapts the project's pkg/logger to the routing Logger
// port, keeping the application ring free of a direct logger import.
package logadapter

import (
	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/pkg/logger"
)

// Logger implements port.Logger over pkg/logger.
type Logger struct{}

// New returns the adapter.
func New() Logger { return Logger{} }

func (Logger) Info(msg string, kv ...any)  { logger.Info(msg, kv...) }
func (Logger) Warn(msg string, kv ...any)  { logger.Warn(msg, kv...) }
func (Logger) Error(msg string, kv ...any) { logger.Error(msg, kv...) }

var _ port.Logger = Logger{}
