package routing

import (
	"errors"
	"testing"
	"time"
)

func TestShardFor(t *testing.T) {
	tests := []struct {
		name string
		s    SocketID
		k    int
		want int
	}{
		{"k_zero_collapses_to_zero", "sock-a", 0, 0},
		{"k_one_collapses_to_zero", "sock-a", 1, 0},
		{"k_negative_collapses_to_zero", "sock-a", -5, 0},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := ShardFor(tc.s, tc.k); got != tc.want {
				t.Fatalf("ShardFor(%q, %d) = %d, want %d", tc.s, tc.k, got, tc.want)
			}
		})
	}
}

func TestShardFor_SameSocket_SameShard(t *testing.T) {
	s := SocketID("stable-socket-id")
	k := 8
	a := ShardFor(s, k)
	b := ShardFor(s, k)
	if a != b {
		t.Fatalf("same socket mapped to different shards: %d vs %d", a, b)
	}
	if a < 0 || a >= k {
		t.Fatalf("shard %d out of range [0, %d)", a, k)
	}
}

func TestShardFor_DifferentSockets_CanDiffer(t *testing.T) {
	k := 16
	seen := map[int]bool{}
	for i := 0; i < 200; i++ {
		seen[ShardFor(SocketID(string(rune('a'+i%26))+string(rune('0'+i%10))+string(rune(i))), k)] = true
	}
	if len(seen) < 2 {
		t.Fatal("expected different sockets to hash to multiple shards over many inputs")
	}
}

func TestBuildRoutingTable_EmptySessions(t *testing.T) {
	table := BuildRoutingTable(nil, 4)
	if !table.IsEmpty() || table.Len() != 0 {
		t.Fatalf("expected empty table, got len=%d", table.Len())
	}
	if buckets := table.Buckets(); len(buckets) != 0 {
		t.Fatalf("expected no buckets, got %d", len(buckets))
	}
}

func TestBuildRoutingTable_SkipsEmptyNodeOrSocket(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	sessions := []Session{
		{UserID: "u", DeviceID: "d", SocketID: "", NodeID: "n1", Epoch: 1, ConnectedAt: at},
		{UserID: "u", DeviceID: "d", SocketID: "s1", NodeID: "", Epoch: 1, ConnectedAt: at},
		{UserID: "u", DeviceID: "d", SocketID: "s2", NodeID: "n1", Epoch: 1, ConnectedAt: at},
	}
	table := BuildRoutingTable(sessions, 4)
	if table.Len() != 1 {
		t.Fatalf("len = %d, want 1 (only valid session)", table.Len())
	}
}

func TestBuildRoutingTable_DedupesBySocketID(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	sessions := []Session{
		{UserID: "u1", DeviceID: "d1", SocketID: "sock-dup", NodeID: "n1", Epoch: 1, ConnectedAt: at},
		{UserID: "u2", DeviceID: "d2", SocketID: "sock-dup", NodeID: "n2", Epoch: 2, ConnectedAt: at},
		{UserID: "u3", DeviceID: "d3", SocketID: "sock-other", NodeID: "n1", Epoch: 1, ConnectedAt: at},
	}
	table := BuildRoutingTable(sessions, 4)
	if table.Len() != 2 {
		t.Fatalf("len = %d, want 2 (deduped)", table.Len())
	}
	// First occurrence wins — sock-dup on n1
	buckets := table.Buckets()
	foundOnN1 := false
	foundOnN2 := false
	for _, b := range buckets {
		for _, sid := range b.SocketIDs {
			if sid == "sock-dup" {
				if b.NodeID == "n1" {
					foundOnN1 = true
				}
				if b.NodeID == "n2" {
					foundOnN2 = true
				}
			}
		}
	}
	if !foundOnN1 || foundOnN2 {
		t.Fatalf("first occurrence should win: onN1=%v onN2=%v", foundOnN1, foundOnN2)
	}
}

func TestBuildRoutingTable_BucketsDeterministicOrder(t *testing.T) {
	at := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	sessions := []Session{
		{SocketID: "s-z", NodeID: "node-b", Epoch: 1, ConnectedAt: at},
		{SocketID: "s-a", NodeID: "node-a", Epoch: 1, ConnectedAt: at},
		{SocketID: "s-m", NodeID: "node-a", Epoch: 1, ConnectedAt: at},
		{SocketID: "s-b", NodeID: "node-b", Epoch: 1, ConnectedAt: at},
	}
	a := BuildRoutingTable(sessions, 1).Buckets()
	b := BuildRoutingTable(sessions, 1).Buckets()
	if len(a) != len(b) {
		t.Fatalf("bucket count mismatch: %d vs %d", len(a), len(b))
	}
	for i := range a {
		if a[i].NodeID != b[i].NodeID || a[i].Shard != b[i].Shard {
			t.Fatalf("non-deterministic buckets at %d: %+v vs %+v", i, a[i], b[i])
		}
		if len(a[i].SocketIDs) != len(b[i].SocketIDs) {
			t.Fatalf("socket list length mismatch")
		}
		for j := range a[i].SocketIDs {
			if a[i].SocketIDs[j] != b[i].SocketIDs[j] {
				t.Fatalf("non-deterministic socket order")
			}
		}
	}
	// With k=1 all on shard 0; nodes sorted: node-a then node-b
	if a[0].NodeID != "node-a" {
		t.Fatalf("first bucket node = %s, want node-a", a[0].NodeID)
	}
}

func TestRecipient_TargetsDevice(t *testing.T) {
	if (Recipient{UserID: "u"}).TargetsDevice() {
		t.Fatal("empty DeviceID should not target device")
	}
	if !(Recipient{UserID: "u", DeviceID: "d"}).TargetsDevice() {
		t.Fatal("non-empty DeviceID should target device")
	}
}

func TestOutboundMessage_Validate(t *testing.T) {
	tests := []struct {
		name    string
		msg     OutboundMessage
		wantErr error
	}{
		{
			name:    "valid",
			msg:     OutboundMessage{MessageID: "m1", Recipients: []Recipient{{UserID: "u"}}},
			wantErr: nil,
		},
		{
			name:    "empty_message_id",
			msg:     OutboundMessage{MessageID: "", Recipients: []Recipient{{UserID: "u"}}},
			wantErr: ErrEmptyMessageID,
		},
		{
			name:    "nil_recipients",
			msg:     OutboundMessage{MessageID: "m1", Recipients: nil},
			wantErr: ErrNoRecipients,
		},
		{
			name:    "empty_recipients",
			msg:     OutboundMessage{MessageID: "m1", Recipients: []Recipient{}},
			wantErr: ErrNoRecipients,
		},
		{
			name:    "empty_id_checked_before_recipients",
			msg:     OutboundMessage{MessageID: "", Recipients: nil},
			wantErr: ErrEmptyMessageID,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.msg.Validate()
			if tc.wantErr == nil {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				return
			}
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

func TestDomainSentinelErrors_Distinct(t *testing.T) {
	sentinels := []error{
		ErrInvalidUserID,
		ErrInvalidDeviceID,
		ErrInvalidSocketID,
		ErrInvalidNodeID,
		ErrInvalidEpoch,
		ErrEmptyMessageID,
		ErrNoRecipients,
	}
	for i, a := range sentinels {
		for j, b := range sentinels {
			if i == j {
				if !errors.Is(a, b) {
					t.Fatalf("sentinel %v should match itself", a)
				}
				continue
			}
			if errors.Is(a, b) {
				t.Fatalf("sentinels must be distinct: %v vs %v", a, b)
			}
		}
	}
}
