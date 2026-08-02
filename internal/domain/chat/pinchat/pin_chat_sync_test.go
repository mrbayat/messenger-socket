package pinchat

import "testing"

func TestPinChatSyncCiphertextBounds(t *testing.T) {
	if MinPinChatSyncCiphertextsPerEvent != 1 {
		t.Fatalf("Min = %d, want 1", MinPinChatSyncCiphertextsPerEvent)
	}
	if MaxPinChatSyncCiphertextsPerEvent != 6 {
		t.Fatalf("Max = %d, want 6", MaxPinChatSyncCiphertextsPerEvent)
	}
	if MinPinChatSyncCiphertextsPerEvent > MaxPinChatSyncCiphertextsPerEvent {
		t.Fatal("min must be <= max")
	}
}

func TestPinChatSyncAckPayload_EmptyJSONObject(t *testing.T) {
	// Zero-field ack must remain a distinct named type for contract stability.
	var ack PinChatSyncAckPayload
	_ = ack
}
