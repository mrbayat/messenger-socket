package chatfolder

import "testing"

func TestChatFolderSyncCiphertextBounds(t *testing.T) {
	if MinChatFolderSyncCiphertextsPerEvent != 1 {
		t.Fatalf("Min = %d, want 1", MinChatFolderSyncCiphertextsPerEvent)
	}
	if MaxChatFolderSyncCiphertextsPerEvent != 2 {
		t.Fatalf("Max = %d, want 2", MaxChatFolderSyncCiphertextsPerEvent)
	}
	if MinChatFolderSyncCiphertextsPerEvent > MaxChatFolderSyncCiphertextsPerEvent {
		t.Fatal("min must be <= max")
	}
}
