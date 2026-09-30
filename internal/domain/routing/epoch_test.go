package routing

import "testing"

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
