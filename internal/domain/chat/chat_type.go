package chat

// ChatType is the strongly-typed enum identifying which kind of
// conversation a user is interacting with. The wire values match the
// cross-platform contract (TypeScript clients also speak these
// strings).
//
// Originally introduced in Phase 9 (where it lived in the presence
// package alongside ActiveChatSession). Phase 16 promoted it to the
// chat domain — its natural home, since chat type describes a chat,
// not a presence state. Existing consumers (active-chat-session
// service, chat-join handler) reference chat.ChatType directly.
//
// DIRECT is fully implemented across services; GROUP and CHANNEL are
// reserved enum values — services reject them with
// ErrChatTypeNotSupported until per-type logic lands.
type ChatType string

const (
	ChatTypeDirect  ChatType = "DIRECT"
	ChatTypeGroup   ChatType = "GROUP"
	ChatTypeChannel ChatType = "CHANNEL"
)

// IsValid reports whether c is one of the canonical values. Use it as
// the boundary check before any I/O.
func (c ChatType) IsValid() bool {
	switch c {
	case ChatTypeDirect, ChatTypeGroup, ChatTypeChannel:
		return true
	default:
		return false
	}
}
