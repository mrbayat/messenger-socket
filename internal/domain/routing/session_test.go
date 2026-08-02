package routing

import (
	"errors"
	"testing"
	"time"
)

func TestNewSession_ValidInput_ReturnsSession(t *testing.T) {
	connectedAt := time.Date(2024, 6, 15, 12, 0, 0, 0, time.UTC)
	meta := map[string]string{"client": "ios"}

	s, err := NewSession("user-1", "dev-1", "sock-1", "node-1", 1, connectedAt, meta)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if s.UserID != "user-1" || s.DeviceID != "dev-1" || s.SocketID != "sock-1" || s.NodeID != "node-1" {
		t.Fatalf("unexpected ids: %+v", s)
	}
	if s.Epoch != 1 {
		t.Fatalf("epoch = %d, want 1", s.Epoch)
	}
	if !s.ConnectedAt.Equal(connectedAt) {
		t.Fatalf("ConnectedAt = %v, want %v", s.ConnectedAt, connectedAt)
	}
	if !s.LastHeartbeatAt.Equal(connectedAt) {
		t.Fatalf("LastHeartbeatAt should initialize to ConnectedAt, got %v", s.LastHeartbeatAt)
	}
	if s.Meta["client"] != "ios" {
		t.Fatalf("meta not preserved: %+v", s.Meta)
	}
}

func TestNewSession_InvalidInputs_ReturnSentinelErrors(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := []struct {
		name    string
		user    UserID
		device  DeviceID
		socket  SocketID
		node    NodeID
		epoch   Epoch
		wantErr error
	}{
		{"empty_user", "", "d", "s", "n", 1, ErrInvalidUserID},
		{"pipe_in_user", "u|x", "d", "s", "n", 1, ErrInvalidUserID},
		{"empty_device", "u", "", "s", "n", 1, ErrInvalidDeviceID},
		{"pipe_in_device", "u", "d|x", "s", "n", 1, ErrInvalidDeviceID},
		{"empty_socket", "u", "d", "", "n", 1, ErrInvalidSocketID},
		{"pipe_in_socket", "u", "d", "s|x", "n", 1, ErrInvalidSocketID},
		{"empty_node", "u", "d", "s", "", 1, ErrInvalidNodeID},
		{"pipe_in_node", "u", "d", "s", "n|x", 1, ErrInvalidNodeID},
		{"zero_epoch", "u", "d", "s", "n", 0, ErrInvalidEpoch},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewSession(tc.user, tc.device, tc.socket, tc.node, tc.epoch, at, nil)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestNewSession_ColonInID_CurrentlyAccepted(t *testing.T) {
	// Comment mentions ":" rejection but valid() only rejects "|". Pin current behavior.
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewSession("user:1", "dev:1", "sock:1", "node:1", 1, at, nil)
	if err != nil {
		t.Fatalf("colon in IDs should currently be accepted: %v", err)
	}
	if s.UserID != "user:1" {
		t.Fatalf("unexpected user: %s", s.UserID)
	}
}

func TestNewSession_UnicodeIDs_Accepted(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewSession("کاربر", "دستگاه", "سوکت", "نود", 1, at, nil)
	if err != nil {
		t.Fatalf("unicode IDs should be accepted: %v", err)
	}
	if s.UserID != "کاربر" {
		t.Fatalf("unicode not preserved: %s", s.UserID)
	}
}

func TestSession_WithHeartbeat_DoesNotMutateOriginal(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewSession("u", "d", "s", "n", 1, at, nil)
	if err != nil {
		t.Fatal(err)
	}
	later := at.Add(30 * time.Second)
	updated := s.WithHeartbeat(later)
	if !s.LastHeartbeatAt.Equal(at) {
		t.Fatal("original session was mutated")
	}
	if !updated.LastHeartbeatAt.Equal(later) {
		t.Fatalf("updated heartbeat = %v, want %v", updated.LastHeartbeatAt, later)
	}
}

func TestSession_WithEpoch_DoesNotMutateOriginal(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	s, err := NewSession("u", "d", "s", "n", 1, at, nil)
	if err != nil {
		t.Fatal(err)
	}
	updated := s.WithEpoch(42)
	if s.Epoch != 1 {
		t.Fatal("original session epoch was mutated")
	}
	if updated.Epoch != 42 {
		t.Fatalf("updated epoch = %d, want 42", updated.Epoch)
	}
}

func TestID_String(t *testing.T) {
	if UserID("abc").String() != "abc" {
		t.Fatal("UserID.String mismatch")
	}
	if DeviceID("abc").String() != "abc" {
		t.Fatal("DeviceID.String mismatch")
	}
	if SocketID("abc").String() != "abc" {
		t.Fatal("SocketID.String mismatch")
	}
	if NodeID("abc").String() != "abc" {
		t.Fatal("NodeID.String mismatch")
	}
}

func TestValid_RejectsEmptyAndPipe(t *testing.T) {
	tests := []struct {
		id   string
		want bool
	}{
		{"", false},
		{"|", false},
		{"a|b", false},
		{"|leading", false},
		{"trailing|", false},
		{"ok", true},
		{"with:colon", true}, // current behavior: colon allowed
		{"with space", true},
		{"emoji-😀", true},
	}
	for _, tc := range tests {
		got := valid(tc.id)
		if got != tc.want {
			t.Errorf("valid(%q) = %v, want %v", tc.id, got, tc.want)
		}
	}
}
