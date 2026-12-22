package syncdevicebootstrapbatch

import (
	"encoding/json"
	"fmt"

	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/validate"
)

// chatRules is everything about a conversation and its messages that
// depends on the chat type. There is exactly one value per accepted
// chat type — directRules (rules_direct.go) and groupRules
// (rules_group.go) — and nothing else in the package branches on the
// chat type: validation (validate.go) and normalisation (normalize.go)
// only ask the rules.
//
// How to change the contract:
//
//   - Change a rule of one chat type        → edit that type's rules_*.go.
//   - Make a field differ between the types → add a knob here, set it in
//     every rules_*.go, and consult it at the field's line in
//     validate.go (the completeness test fails for any rule set that
//     leaves a knob unset).
//   - Accept a new chat type                → add a rules_<type>.go and
//     register it in rulesByChatType.
//   - Change a rule both types share        → edit validate.go.
type chatRules struct {
	// --- conversation ---

	// receiverUserID: whether the peer's user id must be sent. Whenever
	// it is sent non-empty it must be a UUIDv7.
	receiverUserID presence
	// receiverUnreadMessage: whether the unread counter must be sent.
	// Whenever it is sent it must be non-negative (0 is valid).
	receiverUnreadMessage presence

	// --- message ---

	// messageID is the id scheme of the conversation's messages. It
	// applies to messageId and to replyToMessageId, which points at a
	// message of the same conversation.
	messageID idScheme
	// messageType reports whether a (non-empty) messageType value is
	// one this chat type accepts.
	messageType func(value string) bool
	// systemPayload is how the optional systemPayload object is
	// treated.
	systemPayload systemPayloadPolicy
}

// defaultChatType is the chat type of a conversation that does not
// send chatType (the pre-chatType contract).
const defaultChatType = chat.ChatTypeDirect

// rulesByChatType is the registry of accepted chat types. A chat type
// missing here (CHANNEL, typos, …) is rejected as chatType:
// invalid-enum.
var rulesByChatType = map[chat.ChatType]chatRules{
	chat.ChatTypeDirect: directRules,
	chat.ChatTypeGroup:  groupRules,
}

// chatTypeOrDefault resolves the effective chat type: a missing /
// empty chatType means defaultChatType. Any other value is returned
// as-is for rules() to judge.
func (c conversation) chatTypeOrDefault() chat.ChatType {
	if c.ChatType == "" {
		return defaultChatType
	}
	return c.ChatType
}

// rules selects the rule set of the conversation's effective chat
// type. ok is false when the chat type is not accepted on this event.
func (c conversation) rules() (rules chatRules, ok bool) {
	rules, ok = rulesByChatType[c.chatTypeOrDefault()]
	return rules, ok
}

// --- knob types ---------------------------------------------------------

// presence says whether a field must be sent. The zero value is
// deliberately neither, so a rule set that forgets a knob is caught by
// the completeness test instead of silently meaning "optional".
type presence int

const (
	required presence = iota + 1
	optional
)

// idScheme validates ids of one scheme. check rejects an empty value;
// checkOptional accepts it (the field was sent but left blank).
type idScheme struct {
	check         func(field, value string) error
	checkOptional func(field, value string) error
}

var (
	// uuidV7IDs: ids minted by clients / the direct messaging path.
	uuidV7IDs = idScheme{check: validate.UUIDv7, checkOptional: validate.OptionalUUIDv7}
	// timeUUIDIDs: TIMEUUID (UUID v1) ids assigned by the group
	// messaging service.
	timeUUIDIDs = idScheme{check: validate.TIMEUUID, checkOptional: validate.OptionalTIMEUUID}
)

// systemPayloadPolicy is how a chat type treats batchMessage.SystemPayload.
// Both halves of each policy live here: what validation says about the
// value (check) and what is forwarded to the service (forwarded).
type systemPayloadPolicy int

const (
	// systemPayloadNotProcessed: the field does not exist for this chat
	// type. Whatever the client sent is not validated and never reaches
	// the forwarded document — it is dropped, not rejected.
	systemPayloadNotProcessed systemPayloadPolicy = iota + 1
	// systemPayloadOptionalObject: the field may be omitted or an
	// explicit null (both mean "none"); otherwise it must be a JSON
	// object, kept opaque and forwarded as-is.
	systemPayloadOptionalObject
)

// check validates a message's systemPayload under the policy.
func (p systemPayloadPolicy) check(field string, m batchMessage) error {
	if p == systemPayloadOptionalObject && m.hasSystemPayload() && !isJSONObject(m.SystemPayload) {
		return fmt.Errorf("%s: must be an object", field)
	}
	return nil
}

// forwarded returns the systemPayload to put in the forwarded
// document: nil (the key is omitted) unless the policy processes the
// field and the message actually carries a value. An explicit null is
// never forwarded.
func (p systemPayloadPolicy) forwarded(m batchMessage) json.RawMessage {
	if p == systemPayloadOptionalObject && m.hasSystemPayload() {
		return m.SystemPayload
	}
	return nil
}
