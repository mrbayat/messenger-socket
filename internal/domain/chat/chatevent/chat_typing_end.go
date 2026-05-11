package chatevent

// ChatTypingEndEvent is the wire payload broadcast on the
// CHAT_TYPING_END event. JSON tags use camelCase to match the
// cross-platform contract.
//
// Unlike ChatTypingStartEvent there is no MessageType field: when a
// user stops typing, the receiver does not need to know which
// content kind they were composing — they just need to clear the
// typing indicator. SenderID is the resolved originator.
type ChatTypingEndEvent struct {
	ChatID   string `json:"chatId"`
	SenderID string `json:"senderId"`
}
