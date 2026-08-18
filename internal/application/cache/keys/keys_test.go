package keys

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"socket-gateway-service/internal/domain/chat/directmessage"
)

// These tests pin the exact wire format of every cache key. The key
// strings are cross-service / cross-process contracts, so an accidental
// format change must fail loudly here.

func TestAccountKeys(t *testing.T) {
	assert.Equal(t, "account:privacy:u1", AccountPrivacy("u1"))
	assert.Equal(t, "account:notification:u1", AccountNotification("u1"))
}

func TestCallKeys(t *testing.T) {
	assert.Equal(t, "call:room:r1", CallRoom("r1"))
	assert.Equal(t, "call:members:r1", CallMembers("r1"))
}

func TestContactKeys(t *testing.T) {
	assert.Equal(t, "contacts:u1:outgoing", ContactsOutgoing("u1"))
	assert.Equal(t, "contacts:u1:incoming", ContactsIncoming("u1"))
}

func TestAdminKeys(t *testing.T) {
	assert.Equal(t, "admin:online-device:u1", AdminOnlineDevice("u1"))
}

func TestBlockKeys(t *testing.T) {
	assert.Equal(t, "block:user:u1", UserBlockList("u1"))
}

func TestPresenceKeys(t *testing.T) {
	assert.Equal(t, "presence:u1", PresenceDevicesOnline("u1"))
	assert.Equal(t, "presence:last_seen:u1", PresenceLastSeen("u1"))
	assert.Equal(t, "presence:subs:u1", PresenceSubscribers("u1"))
}

func TestUserDeviceKeys(t *testing.T) {
	assert.Equal(t, "user:u1:devices", UserDevices("u1"))
	assert.Equal(t, "user:u1:online-devices", UserOnlineDevices("u1"))
}

func TestMessageStateKeys(t *testing.T) {
	assert.Equal(t, "message_state:u1", MessageState("u1"))
	assert.Equal(t, "delivered:chat-1", MessageStateDeliveredField("chat-1"))
	assert.Equal(t, "seen:chat-1", MessageStateSeenField("chat-1"))
}

func TestSyncKeys(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:session:d1", BootstrapSession("d1"))
	assert.Equal(t, "sync:device:bootstrap:allow:d1", BootstrapAllow("d1"))
	assert.Equal(t, "sync:device:bootstrap:requested_devices:u1", BootstrapRequestedDevices("u1"))
	assert.Equal(t, "sync:device:bootstrap:batches:s1:0", BootstrapBatch("s1", 0))
	assert.Equal(t, "sync:device:bootstrap:batches:s1:42", BootstrapBatch("s1", 42))
	assert.Equal(t, "sync:device:bootstrap:data:acked:s1", BootstrapDataAcked("s1"))
}

func TestMessageAckHash(t *testing.T) {
	// The {chatID:userID} braces are a Redis Cluster hash-tag pinning all
	// of one (chat,user)'s ack fields to a single slot.
	assert.Equal(t, "deliveryAck:{c1:u1}", MessageAckHash(directmessage.AckTypeDelivered, "c1", "u1"))
	assert.Equal(t, "seenAck:{c1:u1}", MessageAckHash(directmessage.AckTypeSeen, "c1", "u1"))
}

func TestMessageAckHash_DeliveredAndSeenNeverCollide(t *testing.T) {
	delivered := MessageAckHash(directmessage.AckTypeDelivered, "c1", "u1")
	seen := MessageAckHash(directmessage.AckTypeSeen, "c1", "u1")
	assert.NotEqual(t, delivered, seen, "DELIVERED and SEEN markers must occupy distinct keys")
}

func TestMessageAckHash_UnknownTypeFallsBackToLowercase(t *testing.T) {
	// An unclassified AckType falls back to the lowercased enum so it is
	// never silently aliased onto an existing namespace.
	got := MessageAckHash(directmessage.AckType("CUSTOM"), "c1", "u1")
	assert.Equal(t, "customAck:{c1:u1}", got)
}
