package chat

// GroupMessageKind is the numeric message-kind discriminator GROUP
// conversations use on the wire. Unlike MessageType (DIRECT content
// types, lowercase words), group messages are tagged with a small
// numeric code. The canonical wire form is the decimal string of the
// code ("1".."4"); inbound decoders that receive a JSON number
// normalise it to this string form before validation.
type GroupMessageKind string

const (
	KindMessage GroupMessageKind = "1"
	KindDelete  GroupMessageKind = "2"
	KindEdit    GroupMessageKind = "3"
	KindStatus  GroupMessageKind = "4"
)

// IsValid reports whether k is one of the canonical values.
func (k GroupMessageKind) IsValid() bool {
	switch k {
	case KindMessage, KindDelete, KindEdit, KindStatus:
		return true
	default:
		return false
	}
}
