package deferrednoop

import (
	"bytes"
	"context"
	"io"
	"os"
	"strings"
	"testing"

	"socket-gateway-service/internal/application/port"
)

// Compile-time drop-in guarantees: swapping a real adapter back in
// later only requires changing the Wire binding — method sets match.
var (
	_ port.Emitter    = (*DeferredNoopEmitter)(nil)
	_ port.RoomJoiner = (*DeferredNoopRoomJoiner)(nil)
)

func captureStdout(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	orig := os.Stdout
	os.Stdout = w
	defer func() { os.Stdout = orig }()

	fn()

	_ = w.Close()
	var buf bytes.Buffer
	if _, err := io.Copy(&buf, r); err != nil {
		t.Fatalf("read stdout: %v", err)
	}
	_ = r.Close()
	return buf.String()
}

func assertWarnLogged(t *testing.T, out, substr string) {
	t.Helper()
	if !strings.Contains(out, "[WARN]") {
		t.Fatalf("expected [WARN] in log output, got %q", out)
	}
	if !strings.Contains(out, substr) {
		t.Fatalf("expected %q in log output, got %q", substr, out)
	}
}

func TestDeferredNoopEmitter_WarnsOnEveryMethod(t *testing.T) {
	e := NewDeferredNoopEmitter()
	ctx := context.Background()

	cases := []struct {
		name   string
		call   func() error
		substr string
	}{
		{
			name:   "EmitToSocket",
			call:   func() error { return e.EmitToSocket(ctx, "sock-1", map[string]any{"x": 1}) },
			substr: "deferrednoop.Emitter.EmitToSocket invoked",
		},
		{
			name:   "EmitToRoom",
			call:   func() error { return e.EmitToRoom(ctx, "room-1", nil) },
			substr: "deferrednoop.Emitter.EmitToRoom invoked",
		},
		{
			name:   "EmitToRoomExcept",
			call:   func() error { return e.EmitToRoomExcept(ctx, "room-1", "sock-1", nil) },
			substr: "deferrednoop.Emitter.EmitToRoomExcept invoked",
		},
		{
			name:   "EmitToRooms",
			call:   func() error { return e.EmitToRooms(ctx, []string{"a", "b"}, nil) },
			substr: "deferrednoop.Emitter.EmitToRooms invoked",
		},
		{
			name:   "EmitToAll",
			call:   func() error { return e.EmitToAll(ctx, nil) },
			substr: "deferrednoop.Emitter.EmitToAll invoked",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var callErr error
			out := captureStdout(t, func() { callErr = tc.call() })
			if callErr != nil {
				t.Fatalf("stub must return nil, got %v", callErr)
			}
			assertWarnLogged(t, out, tc.substr)
		})
	}
}

func TestDeferredNoopRoomJoiner_WarnsOnEveryMethod(t *testing.T) {
	j := NewDeferredNoopRoomJoiner()
	ctx := context.Background()

	cases := []struct {
		name   string
		call   func() error
		substr string
	}{
		{
			name:   "Join",
			call:   func() error { return j.Join(ctx, "sock-1", "call:room-1") },
			substr: "deferrednoop.RoomJoiner.Join invoked",
		},
		{
			name:   "Leave",
			call:   func() error { return j.Leave(ctx, "sock-1", "call:room-1") },
			substr: "deferrednoop.RoomJoiner.Leave invoked",
		},
		{
			name:   "EvictAll",
			call:   func() error { return j.EvictAll(ctx, "call:room-1") },
			substr: "deferrednoop.RoomJoiner.EvictAll invoked",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var callErr error
			out := captureStdout(t, func() { callErr = tc.call() })
			if callErr != nil {
				t.Fatalf("stub must return nil, got %v", callErr)
			}
			assertWarnLogged(t, out, tc.substr)
		})
	}
}
