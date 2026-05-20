// Package logger is a tiny fmt.Println-based event logger used across
// the gateway. It is intentionally dependency-free: every call resolves
// to a single fmt.Println so logs land on stdout in the same order they
// were produced, with no hidden buffering.
//
// Format:
//
//	2026-05-20T14:03:11.482Z [LEVEL] message key1=value1 key2=value2
//
// Usage:
//
//	logger.Info("socket connected", "socket_id", id)
//	logger.Warn("auth denied", "socket_id", id, "event", name)
//	logger.Error("redis lookup failed", "err", err)
//
// Pass key/value pairs as a flat variadic list; an odd trailing key is
// rendered with an empty value so a misuse is visible rather than
// silently dropped.
package logger

import (
	"fmt"
	"strings"
	"time"
)

// Level is the severity tag printed in brackets after the timestamp.
type Level string

const (
	LevelDebug Level = "DEBUG"
	LevelInfo  Level = "INFO"
	LevelWarn  Level = "WARN"
	LevelError Level = "ERROR"
)

// Event prints a single log line at the given level. Lower-level
// helpers (Info/Warn/...) wrap this; call Event directly when the
// level is dynamic.
func Event(level Level, msg string, kv ...any) {
	var b strings.Builder
	b.WriteString(time.Now().UTC().Format("2006-01-02T15:04:05.000Z"))
	b.WriteString(" [")
	b.WriteString(string(level))
	b.WriteString("] ")
	b.WriteString(msg)
	for i := 0; i < len(kv); i += 2 {
		key := fmt.Sprint(kv[i])
		var val string
		if i+1 < len(kv) {
			val = fmt.Sprint(kv[i+1])
		}
		b.WriteByte(' ')
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(val)
	}
	fmt.Println(b.String())
}

func Debug(msg string, kv ...any) { Event(LevelDebug, msg, kv...) }
func Info(msg string, kv ...any)  { Event(LevelInfo, msg, kv...) }
func Warn(msg string, kv ...any)  { Event(LevelWarn, msg, kv...) }
func Error(msg string, kv ...any) { Event(LevelError, msg, kv...) }
