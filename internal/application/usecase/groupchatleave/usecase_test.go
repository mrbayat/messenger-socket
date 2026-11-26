package groupchatleave_test

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/application/usecase/groupchatleave"
	"socket-gateway-service/internal/domain/groupmessaging"
)

type stubSessions struct {
	data socketsession.UserSessionData
	ok   bool
}

func (s *stubSessions) Set(string, socketsession.UserSessionData) {}
func (s *stubSessions) Get(string) (socketsession.UserSessionData, bool) {
	return s.data, s.ok
}
func (s *stubSessions) Delete(string)                                {}
func (s *stubSessions) UpdateTokenExpireTime(string, time.Time) bool { return false }
func (s *stubSessions) SetActive(string, bool) (bool, bool)          { return false, false }

type stubErrors struct {
	badRequest    bool
	internalError bool
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error {
	e.badRequest = true
	return nil
}
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.internalError = true
	return nil
}
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

type stubAsync struct {
	runInline bool
	runCount  int
}

func (a *stubAsync) Run(fn func(ctx context.Context)) {
	a.runCount++
	if a.runInline {
		fn(context.Background())
	}
}

type stubPresence struct {
	groupID string
	userID  string
	calls   int
	err     error
}

func (p *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (p *stubPresence) SubscribeGroup(context.Context, string, string) error    { return nil }
func (p *stubPresence) Unsubscribe(context.Context, string, string) error       { return nil }
func (p *stubPresence) UnsubscribeGroup(_ context.Context, groupID, userID string) error {
	p.calls++
	p.groupID = groupID
	p.userID = userID
	return p.err
}
func (p *stubPresence) Subscribers(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
	return nil, nil
}
func (p *stubPresence) GroupSubscribers(context.Context, []string) (map[string][]string, error) {
	return nil, nil
}

func newService(
	presence *stubPresence,
	async *stubAsync,
	errs *stubErrors,
	sessions *stubSessions,
) *groupchatleave.Service {
	if presence == nil {
		presence = &stubPresence{}
	}
	if async == nil {
		async = &stubAsync{}
	}
	if errs == nil {
		errs = &stubErrors{}
	}
	if sessions == nil {
		sessions = &stubSessions{}
	}
	return groupchatleave.NewService(presence, async, errs, sessions)
}

func TestHandle_MissingSession_SilentNoop(t *testing.T) {
	err := newService(nil, nil, nil, nil).Handle(
		context.Background(), "s1",
		groupmessaging.GroupChatLeavePayload{GroupID: "018f0000-0000-7000-8000-000000000001"},
	)
	require.NoError(t, err)
}

func TestHandle_InvalidGroupID_BadRequest(t *testing.T) {
	errs := &stubErrors{}
	err := newService(nil, nil, errs, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "s1", groupmessaging.GroupChatLeavePayload{GroupID: "not-uuid"})
	require.NoError(t, err)
	assert.True(t, errs.badRequest)
}

func TestHandle_Valid_UnsubscribeGroup(t *testing.T) {
	const gid = "018f0000-0000-7000-8000-000000000001"
	presence := &stubPresence{}
	async := &stubAsync{runInline: true}

	err := newService(presence, async, nil, &stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}).Handle(context.Background(), "sock", groupmessaging.GroupChatLeavePayload{GroupID: gid})
	require.NoError(t, err)

	assert.Equal(t, 1, async.runCount)
	assert.Equal(t, 1, presence.calls)
	assert.Equal(t, gid, presence.groupID)
	assert.Equal(t, "u1", presence.userID)
}
