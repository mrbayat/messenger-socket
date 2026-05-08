package presence

// ChatType is the strongly-typed enum identifying which kind of
// conversation a user has open. The wire values match the cross-
// platform contract (TypeScript clients also speak these strings).
//
// Phase 9 implements only ChatTypeDirect; ChatTypeGroup and
// ChatTypeChannel are reserved — the service rejects them with
// ErrChatTypeNotSupported. Future phases register the per-type logic
// without changing the enum.
type ChatType string

const (
	ChatTypeDirect  ChatType = "DIRECT"
	ChatTypeGroup   ChatType = "GROUP"
	ChatTypeChannel ChatType = "CHANNEL"
)

// IsValid reports whether c is one of the canonical values. Use it as
// the boundary check before any storage I/O.
func (c ChatType) IsValid() bool {
	switch c {
	case ChatTypeDirect, ChatTypeGroup, ChatTypeChannel:
		return true
	default:
		return false
	}
}
