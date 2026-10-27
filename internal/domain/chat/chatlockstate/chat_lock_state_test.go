package chatlockstate

import "testing"

func TestChatLockStateCiphertextBounds(t *testing.T) {
	if MinChatLockStateCiphertextsPerEvent != 1 {
		t.Fatalf("Min = %d, want 1", MinChatLockStateCiphertextsPerEvent)
	}
	if MaxChatLockStateCiphertextsPerEvent != 2 {
		t.Fatalf("Max = %d, want 2", MaxChatLockStateCiphertextsPerEvent)
	}
	if MinChatLockStateCiphertextsPerEvent > MaxChatLockStateCiphertextsPerEvent {
		t.Fatal("min must be <= max")
	}
}
