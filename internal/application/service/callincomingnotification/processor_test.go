package callincomingnotification_test

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"

	accountsvc "socket-gateway-service/internal/application/service/account"
	adminonlinedevicesvc "socket-gateway-service/internal/application/service/adminonlinedevice"
	"socket-gateway-service/internal/application/service/callincomingnotification"
	notificationpublishersvc "socket-gateway-service/internal/application/service/notificationpublisher"
	"socket-gateway-service/internal/domain/notification"
)

type syncRunner struct{}

func (syncRunner) Run(fn func(ctx context.Context)) { fn(context.Background()) }

type fakePresence struct {
	adminonlinedevicesvc.AdminOnlineDeviceService
	online bool
	err    error
}

func (p *fakePresence) GetPrimaryDevice(context.Context, string) (string, bool, error) {
	return "", p.online, p.err
}
func (p *fakePresence) OfflineUserIDs(context.Context, []string) ([]string, error) {
	return nil, errors.New("unused")
}

type fakeAccount struct {
	accountsvc.UserAccountService
	disabled bool
	err      error
	calls    []string
}

func (a *fakeAccount) PushNotificationsDisabled(_ context.Context, userID string) (bool, error) {
	a.calls = append(a.calls, userID)
	return a.disabled, a.err
}

type fakeBuffer struct {
	notification.NotificationBuffer
	sent []string
}

func (b *fakeBuffer) Send(_ context.Context, userID string, _ []byte) error {
	b.sent = append(b.sent, userID)
	return nil
}

func newProcessor(presence *fakePresence, account *fakeAccount) (*callincomingnotification.Service, *fakeBuffer) {
	buf := &fakeBuffer{}
	return callincomingnotification.NewService(presence, account, notificationpublishersvc.NewService(buf), syncRunner{}), buf
}

func process(svc *callincomingnotification.Service) {
	svc.Process(context.Background(), "callee-1", "caller-1", "caller-dev", "room-1", "audio", "direct", "Ada")
}

func TestProcess_OfflineAndPushEnabled_Publishes(t *testing.T) {
	account := &fakeAccount{}
	svc, buf := newProcessor(&fakePresence{}, account)

	process(svc)

	assert.Equal(t, []string{"callee-1"}, account.calls, "settings checked for the callee")
	assert.NotEmpty(t, buf.sent)
}

func TestProcess_OfflineAndPushDisabled_Skips(t *testing.T) {
	svc, buf := newProcessor(&fakePresence{}, &fakeAccount{disabled: true})

	process(svc)

	assert.Empty(t, buf.sent)
}

func TestProcess_SettingsLookupError_Skips(t *testing.T) {
	svc, buf := newProcessor(&fakePresence{}, &fakeAccount{err: errors.New("account down")})

	process(svc)

	assert.Empty(t, buf.sent)
}

func TestProcess_Online_SkipsWithoutSettingsLookup(t *testing.T) {
	account := &fakeAccount{}
	svc, buf := newProcessor(&fakePresence{online: true}, account)

	process(svc)

	assert.Empty(t, buf.sent)
	assert.Empty(t, account.calls, "online callees never pay for the settings lookup")
}

func TestProcess_PresenceError_SkipsWithoutSettingsLookup(t *testing.T) {
	account := &fakeAccount{}
	svc, buf := newProcessor(&fakePresence{err: errors.New("redis down")}, account)

	process(svc)

	assert.Empty(t, buf.sent)
	assert.Empty(t, account.calls)
}

func TestProcess_EmptyInput_NoLookups(t *testing.T) {
	account := &fakeAccount{}
	svc, buf := newProcessor(&fakePresence{}, account)

	svc.Process(context.Background(), "", "caller-1", "caller-dev", "room-1", "audio", "direct", "Ada")

	assert.Empty(t, buf.sent)
	assert.Empty(t, account.calls)
}
