package routing

import "testing"

func TestShouldRegister(t *testing.T) {
	tests := []struct {
		name      string
		incoming  Epoch
		stored    Epoch
		hasStored bool
		want      bool
	}{
		{
			name:      "no_prior_record_always_wins",
			incoming:  1,
			stored:    0,
			hasStored: false,
			want:      true,
		},
		{
			name:      "no_prior_record_even_with_zero_incoming",
			incoming:  0,
			stored:    99,
			hasStored: false,
			want:      true,
		},
		{
			name:      "incoming_equal_to_stored_wins",
			incoming:  5,
			stored:    5,
			hasStored: true,
			want:      true,
		},
		{
			name:      "incoming_greater_than_stored_wins",
			incoming:  10,
			stored:    5,
			hasStored: true,
			want:      true,
		},
		{
			name:      "incoming_less_than_stored_refused",
			incoming:  4,
			stored:    5,
			hasStored: true,
			want:      false,
		},
		{
			name:      "incoming_zero_against_nonzero_stored_refused",
			incoming:  0,
			stored:    1,
			hasStored: true,
			want:      false,
		},
		{
			name:      "max_uint64_equal_wins",
			incoming:  ^Epoch(0),
			stored:    ^Epoch(0),
			hasStored: true,
			want:      true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ShouldRegister(tc.incoming, tc.stored, tc.hasStored)
			if got != tc.want {
				t.Fatalf("ShouldRegister(%d, %d, %v) = %v, want %v",
					tc.incoming, tc.stored, tc.hasStored, got, tc.want)
			}
		})
	}
}

func TestShouldDeregister(t *testing.T) {
	tests := []struct {
		name         string
		mine         Epoch
		stored       Epoch
		mySocket     SocketID
		storedSocket SocketID
		want         bool
	}{
		{
			name:         "exact_match_succeeds",
			mine:         7,
			stored:       7,
			mySocket:     "sock-a",
			storedSocket: "sock-a",
			want:         true,
		},
		{
			name:         "older_epoch_same_socket_refused",
			mine:         6,
			stored:       7,
			mySocket:     "sock-a",
			storedSocket: "sock-a",
			want:         false,
		},
		{
			name:         "newer_epoch_same_socket_refused",
			mine:         8,
			stored:       7,
			mySocket:     "sock-a",
			storedSocket: "sock-a",
			want:         false,
		},
		{
			name:         "same_epoch_different_socket_refused",
			mine:         7,
			stored:       7,
			mySocket:     "sock-a",
			storedSocket: "sock-b",
			want:         false,
		},
		{
			name:         "both_mismatched_refused",
			mine:         1,
			stored:       2,
			mySocket:     "sock-a",
			storedSocket: "sock-b",
			want:         false,
		},
		{
			name:         "zero_epochs_matching_succeeds",
			mine:         0,
			stored:       0,
			mySocket:     "sock-a",
			storedSocket: "sock-a",
			want:         true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ShouldDeregister(tc.mine, tc.stored, tc.mySocket, tc.storedSocket)
			if got != tc.want {
				t.Fatalf("ShouldDeregister() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestShouldReap(t *testing.T) {
	tests := []struct {
		name         string
		storedNode   NodeID
		deadNode     NodeID
		storedEpoch  Epoch
		memberEpoch  Epoch
		want         bool
	}{
		{
			name:        "dead_node_and_epoch_not_reasserted",
			storedNode:  "node-1",
			deadNode:    "node-1",
			storedEpoch: 5,
			memberEpoch: 5,
			want:        true,
		},
		{
			name:        "dead_node_stored_epoch_less_than_snapshot",
			storedNode:  "node-1",
			deadNode:    "node-1",
			storedEpoch: 3,
			memberEpoch: 5,
			want:        true,
		},
		{
			name:        "reasserted_with_higher_epoch_refused",
			storedNode:  "node-1",
			deadNode:    "node-1",
			storedEpoch: 10,
			memberEpoch: 5,
			want:        false,
		},
		{
			name:        "different_node_refused_even_with_matching_epoch",
			storedNode:  "node-2",
			deadNode:    "node-1",
			storedEpoch: 5,
			memberEpoch: 5,
			want:        false,
		},
		{
			name:        "different_node_and_higher_epoch_refused",
			storedNode:  "node-2",
			deadNode:    "node-1",
			storedEpoch: 10,
			memberEpoch: 5,
			want:        false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ShouldReap(tc.storedNode, tc.deadNode, tc.storedEpoch, tc.memberEpoch)
			if got != tc.want {
				t.Fatalf("ShouldReap() = %v, want %v", got, tc.want)
			}
		})
	}
}
