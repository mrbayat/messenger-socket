package notificationdispatcher_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"

	"socket-gateway-service/internal/application/service/notificationdispatcher"
	"socket-gateway-service/internal/domain/notification"
)

type stubProvider struct {
	mu    sync.Mutex
	calls []string
	errFor map[string]error
}

func (p *stubProvider) Send(_ context.Context, userID, notificationType string, _ map[string]interface{}) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, userID+":"+notificationType)
	if err, ok := p.errFor[userID]; ok {
		return err
	}
	return nil
}

func TestDispatch_UnsupportedType_NoSend(t *testing.T) {
	p := &stubProvider{}
	svc := notificationdispatcher.NewService(p)
	svc.Dispatch(context.Background(), []string{"u1"}, "not-a-type", map[string]interface{}{"a": 1})
	assert.Empty(t, p.calls)
}

func TestDispatch_Supported_FansOutToAllUsers(t *testing.T) {
	p := &stubProvider{}
	svc := notificationdispatcher.NewService(p)
	svc.Dispatch(context.Background(), []string{"u1", "u2"}, notification.TypeChatDirectNew, nil)
	assert.Equal(t, []string{
		"u1:" + notification.TypeChatDirectNew,
		"u2:" + notification.TypeChatDirectNew,
	}, p.calls)
}

func TestDispatch_PerUserFailure_Continues(t *testing.T) {
	p := &stubProvider{errFor: map[string]error{"u1": errors.New("push failed")}}
	svc := notificationdispatcher.NewService(p)
	svc.Dispatch(context.Background(), []string{"u1", "u2"}, notification.TypeCallIncoming, map[string]interface{}{})
	assert.Equal(t, []string{
		"u1:" + notification.TypeCallIncoming,
		"u2:" + notification.TypeCallIncoming,
	}, p.calls)
}
