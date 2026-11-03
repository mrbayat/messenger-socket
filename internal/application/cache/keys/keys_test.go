package keys

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// These tests pin the exact wire format of every cache key. The key
// strings are cross-service / cross-process contracts, so an accidental
// format change must fail loudly here.

func TestAccountKeys(t *testing.T) {
	assert.Equal(t, "account:privacy:u1", AccountPrivacy("u1"))
	assert.Equal(t, "account:notification:u1", AccountNotification("u1"))
}

func TestGroupKeys(t *testing.T) {
	assert.Equal(t, "group:info:g1", GroupInfo("g1"))
	assert.Equal(t, "group:members:g1", GroupMembers("g1"))
	assert.Equal(t, "user:groups:u1", UserActiveGroups("u1"))
	assert.Equal(t, "_", UserActiveGroupsEmptySentinel)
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
	assert.Equal(t, "presence:last_activity:d1", PresenceLastActivity("d1"))
	assert.Equal(t, "presence:subs:u1", PresenceSubscribers("u1"))
	assert.Equal(t, "presence:group:subs:g1", PresenceGroupSubscribers("g1"))
}

func TestUserDeviceKeys(t *testing.T) {
	assert.Equal(t, "user:u1:devices", UserDevices("u1"))
}

func TestDirectMessageKeys(t *testing.T) {
	assert.Equal(t, "dm:msgid:u1:c1", DirectMessageID("u1", "c1"))
}

func TestSyncKeys(t *testing.T) {
	assert.Equal(t, "sync:device:bootstrap:session:d1", BootstrapSession("d1"))
	assert.Equal(t, "sync:device:bootstrap:allow:d1", BootstrapAllow("d1"))
	assert.Equal(t, "sync:device:bootstrap:batches:s1:0", BootstrapBatch("s1", 0))
	assert.Equal(t, "sync:device:bootstrap:batches:s1:42", BootstrapBatch("s1", 42))
}
