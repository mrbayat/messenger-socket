package routing

import "testing"

func TestEpoch_GreaterOrEqual(t *testing.T) {
	tests := []struct {
		name  string
		e     Epoch
		other Epoch
		want  bool
	}{
		{"equal", 5, 5, true},
		{"greater", 6, 5, true},
		{"less", 4, 5, false},
		{"zero_vs_zero", 0, 0, true},
		{"zero_vs_one", 0, 1, false},
		{"one_vs_zero", 1, 0, true},
		{"max_vs_max", ^Epoch(0), ^Epoch(0), true},
		{"max_minus_one_vs_max", ^Epoch(0) - 1, ^Epoch(0), false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.e.GreaterOrEqual(tc.other); got != tc.want {
				t.Fatalf("Epoch(%d).GreaterOrEqual(%d) = %v, want %v", tc.e, tc.other, got, tc.want)
			}
		})
	}
}

func TestEpoch_Equal(t *testing.T) {
	tests := []struct {
		name  string
		e     Epoch
		other Epoch
		want  bool
	}{
		{"equal", 7, 7, true},
		{"not_equal", 7, 8, false},
		{"zero_equal", 0, 0, true},
		{"zero_vs_nonzero", 0, 1, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.e.Equal(tc.other); got != tc.want {
				t.Fatalf("Epoch(%d).Equal(%d) = %v, want %v", tc.e, tc.other, got, tc.want)
			}
		})
	}
}

func TestEpoch_LessOrEqual(t *testing.T) {
	tests := []struct {
		name  string
		e     Epoch
		other Epoch
		want  bool
	}{
		{"equal", 5, 5, true},
		{"less", 4, 5, true},
		{"greater", 6, 5, false},
		{"zero_vs_zero", 0, 0, true},
		{"zero_vs_one", 0, 1, true},
		{"one_vs_zero", 1, 0, false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.e.LessOrEqual(tc.other); got != tc.want {
				t.Fatalf("Epoch(%d).LessOrEqual(%d) = %v, want %v", tc.e, tc.other, got, tc.want)
			}
		})
	}
}

func TestEpoch_IsZero(t *testing.T) {
	if !Epoch(0).IsZero() {
		t.Fatal("Epoch(0).IsZero() should be true")
	}
	if Epoch(1).IsZero() {
		t.Fatal("Epoch(1).IsZero() should be false")
	}
	if (^Epoch(0)).IsZero() {
		t.Fatal("max Epoch.IsZero() should be false")
	}
}
