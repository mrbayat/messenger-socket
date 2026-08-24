package archivechat

import "testing"

func TestArchiveChatSyncCiphertextBounds(t *testing.T) {
	if MinArchiveChatSyncCiphertextsPerEvent != 1 {
		t.Fatalf("Min = %d, want 1", MinArchiveChatSyncCiphertextsPerEvent)
	}
	if MaxArchiveChatSyncCiphertextsPerEvent != 2 {
		t.Fatalf("Max = %d, want 2", MaxArchiveChatSyncCiphertextsPerEvent)
	}
	if MinArchiveChatSyncCiphertextsPerEvent > MaxArchiveChatSyncCiphertextsPerEvent {
		t.Fatal("min must be <= max")
	}
}
