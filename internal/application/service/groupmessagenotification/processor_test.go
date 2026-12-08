package groupmessagenotification_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	"socket-gateway-service/internal/application/service/groupmessagenotification"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	"socket-gateway-service/internal/domain/notification"
)

type syncRunner struct{}

func (syncRunner) Run(fn func(ctx context.Context)) { fn(context.Background()) }

type fakePresence struct {
	adminonlinedevicesvc.AdminOnlineDeviceService
	offline []string
	err     error
	calls   int
	lastIn  []string
}

func (p *fakePresence) GetPrimaryDevice(context.Context, string) (string, bool, error) {
	return "", false, errors.New("unused")
}


func (p *fakePresence) OfflineUserIDs(_ context.Context, userIDs []string) ([]string, error) {
	p.calls++
	p.lastIn = append([]string(nil), userIDs...)
	if p.err != nil {
		return nil, p.err
	}
	return append([]string(nil), p.offline...), nil
}

type fakeBuffer struct {
	notification.NotificationBuffer
	events []notification.NotificationEventData
}

func (b *fakeBuffer) Send(_ context.Context, _ string, body []byte) error {
	var ev notification.NotificationEventData
	if err := json.Unmarshal(body, &ev); err != nil {
		return err
	}
	b.events = append(b.events, ev)
	return nil
}

func newProcessor(presence *fakePresence) (*groupmessagenotification.Service, *fakeBuffer) {
	buf := &fakeBuffer{}
	return groupmessagenotification.NewService(
		presence,
		notificationpublishersvc.NewService(buf),
		syncRunner{},
	), buf
}

func TestProcess_PublishesSingleEventWithAllOfflineMembers(t *testing.T) {
	presence := &fakePresence{offline: []string{"u-offline-1", "u-offline-2"}}
	svc, buf := newProcessor(presence)

	svc.Process(context.Background(), "g1", "sender", "dev-1", "msg-1", "1",
		[]string{"u-online", "u-offline-1", "sender", "u-offline-2", ""})

	require.Equal(t, 1, presence.calls)
	assert.Equal(t, []string{"u-online", "u-offline-1", "u-offline-2"}, presence.lastIn)
	require.Len(t, buf.events, 1)
	assert.Equal(t, []string{"u-offline-1", "u-offline-2"}, buf.events[0].UserIDs)
	assert.Equal(t, notification.TypeChatGroupNew, buf.events[0].NotificationType)
	assert.Equal(t, "g1", buf.events[0].Payload["groupId"])
	assert.Equal(t, "msg-1", buf.events[0].Payload["messageId"])
	assert.Equal(t, "sender", buf.events[0].Payload["senderUserId"])
	assert.Equal(t, "dev-1", buf.events[0].Payload["senderDeviceId"])
	assert.Equal(t, "1", buf.events[0].Payload["messageType"])
}

func TestProcess_PresenceError_SkipsAll(t *testing.T) {
	svc, buf := newProcessor(&fakePresence{err: errors.New("redis down")})

	svc.Process(context.Background(), "g1", "sender", "dev-1", "msg-1", "1", []string{"u1", "u2"})

	assert.Empty(t, buf.events)
}

func TestProcess_AllOnline_NoPublish(t *testing.T) {
	svc, buf := newProcessor(&fakePresence{offline: []string{}})

	svc.Process(context.Background(), "g1", "sender", "dev-1", "msg-1", "1", []string{"u1", "u2"})

	assert.Empty(t, buf.events)
}

func TestProcess_EmptyInput_NoLookups(t *testing.T) {
	presence := &fakePresence{}
	svc, buf := newProcessor(presence)

	svc.Process(context.Background(), "g1", "sender", "dev-1", "msg-1", "1", nil)

	assert.Equal(t, 0, presence.calls)
	assert.Empty(t, buf.events)
}

func TestProcess_EmptySenderDevice_NoLookups(t *testing.T) {
	presence := &fakePresence{}
	svc, buf := newProcessor(presence)

	svc.Process(context.Background(), "g1", "sender", "", "msg-1", "1", []string{"u-offline"})

	assert.Equal(t, 0, presence.calls)
	assert.Empty(t, buf.events)
}

func TestProcess_NonBodyMessageType_NoLookups(t *testing.T) {
	presence := &fakePresence{}
	svc, buf := newProcessor(presence)

	svc.Process(context.Background(), "g1", "sender", "dev-1", "msg-1", "4", []string{"u-offline"})

	assert.Equal(t, 0, presence.calls)
	assert.Empty(t, buf.events)
}
