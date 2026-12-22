package syncdevicebootstrapbatch

import "socket-gateway-service/internal/domain/chat"

// groupRules is the contract of a GROUP conversation.
var groupRules = chatRules{
	// A group has no single peer: both receiver fields may be left out.
	receiverUserID:        optional,
	receiverUnreadMessage: optional,

	// Group message ids are assigned by the group messaging service.
	messageID: timeUUIDIDs,
	// A kind code: 1 message, 2 delete, 3 edit, 4 status. Clients may
	// send it as a JSON number or string (see flexString); it is always
	// forwarded as a string.
	messageType: func(v string) bool { return chat.GroupMessageKind(v).IsValid() },
	// Carries the system-message details of the group timeline.
	systemPayload: systemPayloadOptionalObject,
}
