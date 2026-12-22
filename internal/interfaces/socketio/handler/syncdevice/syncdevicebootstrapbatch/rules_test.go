package syncdevicebootstrapbatch

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/chat"
)

// A rule set that leaves a knob at its zero value would silently mean
// "no rule". Every registered chat type must set every knob — this
// covers knobs added to chatRules later without touching the test.
func TestUnit_ChatRules_EveryKnobIsSetForEveryChatType(t *testing.T) {
	for chatType, rules := range rulesByChatType {
		v := reflect.ValueOf(rules)
		for i := 0; i < v.NumField(); i++ {
			assert.Falsef(t, v.Field(i).IsZero(),
				"%s rules: knob %q is not set", chatType, v.Type().Field(i).Name)
		}
	}
}

func TestUnit_ChatRules_AcceptedChatTypes(t *testing.T) {
	accepted := make([]chat.ChatType, 0, len(rulesByChatType))
	for chatType := range rulesByChatType {
		accepted = append(accepted, chatType)
	}
	assert.ElementsMatch(t, []chat.ChatType{chat.ChatTypeDirect, chat.ChatTypeGroup}, accepted)

	_, ok := conversation{ChatType: chat.ChatTypeChannel}.rules()
	assert.False(t, ok, "CHANNEL is not accepted on this event")
}

func TestUnit_ChatRules_MissingChatTypeUsesDirectRules(t *testing.T) {
	rules, ok := conversation{}.rules()
	require.True(t, ok)
	assert.Equal(t, directRules.receiverUserID, rules.receiverUserID)
	assert.Equal(t, directRules.systemPayload, rules.systemPayload)
	assert.Equal(t, chat.ChatTypeDirect, defaultChatType)
}

// The DIRECT / GROUP contract, side by side.
func TestUnit_ChatRules_Contract(t *testing.T) {
	assert.Equal(t, required, directRules.receiverUserID)
	assert.Equal(t, required, directRules.receiverUnreadMessage)
	assert.Equal(t, optional, groupRules.receiverUserID)
	assert.Equal(t, optional, groupRules.receiverUnreadMessage)

	assert.NoError(t, directRules.messageID.check("f", validMessageID))
	assert.Error(t, directRules.messageID.check("f", validGroupMessageID))
	assert.NoError(t, groupRules.messageID.check("f", validGroupMessageID))
	assert.Error(t, groupRules.messageID.check("f", validMessageID))
	assert.NoError(t, directRules.messageID.checkOptional("f", ""))
	assert.NoError(t, groupRules.messageID.checkOptional("f", ""))

	assert.True(t, directRules.messageType("text"))
	assert.False(t, directRules.messageType("1"))
	assert.True(t, groupRules.messageType("1"))
	assert.False(t, groupRules.messageType("text"))

	assert.Equal(t, systemPayloadNotProcessed, directRules.systemPayload)
	assert.Equal(t, systemPayloadOptionalObject, groupRules.systemPayload)
}

func TestUnit_SystemPayloadPolicy(t *testing.T) {
	msg := func(raw string) batchMessage {
		if raw == "" {
			return batchMessage{}
		}
		return batchMessage{SystemPayload: []byte(raw)}
	}
	cases := []struct {
		name      string
		policy    systemPayloadPolicy
		raw       string
		wantErr   bool
		forwarded string // "" = key omitted
	}{
		{"object policy: omitted", systemPayloadOptionalObject, "", false, ""},
		{"object policy: null", systemPayloadOptionalObject, "null", false, ""},
		{"object policy: empty object", systemPayloadOptionalObject, "{}", false, "{}"},
		{"object policy: object", systemPayloadOptionalObject, `{"a":1}`, false, `{"a":1}`},
		{"object policy: array", systemPayloadOptionalObject, "[1]", true, "[1]"},
		{"object policy: string", systemPayloadOptionalObject, `"x"`, true, `"x"`},
		{"not processed: omitted", systemPayloadNotProcessed, "", false, ""},
		{"not processed: object", systemPayloadNotProcessed, `{"a":1}`, false, ""},
		{"not processed: array", systemPayloadNotProcessed, "[1]", false, ""},
		{"not processed: null", systemPayloadNotProcessed, "null", false, ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := msg(tc.raw)
			err := tc.policy.check("m.systemPayload", m)
			if tc.wantErr {
				assert.EqualError(t, err, "m.systemPayload: must be an object")
				return // rejected payloads are never normalised
			}
			assert.NoError(t, err)
			assert.Equal(t, tc.forwarded, string(tc.policy.forwarded(m)))
		})
	}
}
