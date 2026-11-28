package listuseractivegroups

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/groupmessaging"
	"socket-gateway-service/internal/domain/response"
	"socket-gateway-service/internal/domain/routing"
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

type stubGroups struct {
	groupIDs []string
	err      error
	userID   string
	calls    int
}

func (g *stubGroups) GetGroupMemberIDs(context.Context, string, string) ([]string, error) {
	return nil, errors.New("unused")
}

func (g *stubGroups) ListUserActiveGroups(_ context.Context, userID string) ([]string, error) {
	g.calls++
	g.userID = userID
	return g.groupIDs, g.err
}

type stubDispatcher struct {
	emits []any
	err   error
}

func (d *stubDispatcher) EmitLocal(_ context.Context, _ string, payload any) error {
	d.emits = append(d.emits, payload)
	return d.err
}
func (d *stubDispatcher) EmitLocalChecked(_ context.Context, _ string, payload any) (bool, error) {
	d.emits = append(d.emits, payload)
	return true, d.err
}
func (d *stubDispatcher) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatcher) RouteToUser(context.Context, string, any) error           { return nil }
func (d *stubDispatcher) RouteToUsers(context.Context, []string, any) error        { return nil }
func (d *stubDispatcher) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubErrors struct {
	internalError bool
}

func (e *stubErrors) EmitBadRequest(context.Context, string) error { return nil }
func (e *stubErrors) EmitInternalError(context.Context, string) error {
	e.internalError = true
	return nil
}
func (e *stubErrors) EmitNotFound(context.Context, string) error           { return nil }
func (e *stubErrors) EmitAccessDenied(context.Context, string) error       { return nil }
func (e *stubErrors) EmitAccessTokenExpired(context.Context, string) error { return nil }

func TestHandle_MissingSession_SilentNoop(t *testing.T) {
	groups := &stubGroups{}
	dispatch := &stubDispatcher{}
	errs := &stubErrors{}
	h := NewHandler(&stubSessions{ok: false}, groups, dispatch, errs)

	err := h.handle(context.Background(), "sock-1", nil)
	require.NoError(t, err)
	assert.Equal(t, 0, groups.calls)
	assert.Empty(t, dispatch.emits)
	assert.False(t, errs.internalError)
}

func TestHandle_MalformedSession_InternalError(t *testing.T) {
	groups := &stubGroups{}
	dispatch := &stubDispatcher{}
	errs := &stubErrors{}
	h := NewHandler(&stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1"},
	}, groups, dispatch, errs)

	err := h.handle(context.Background(), "sock-1", nil)
	require.NoError(t, err)
	assert.Equal(t, 0, groups.calls)
	assert.True(t, errs.internalError)
}

func TestHandle_Success_EmitsGroupIDs(t *testing.T) {
	groups := &stubGroups{groupIDs: []string{"g1", "g2"}}
	dispatch := &stubDispatcher{}
	h := NewHandler(&stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}, groups, dispatch, &stubErrors{})

	err := h.handle(context.Background(), "sock-1", nil)
	require.NoError(t, err)
	assert.Equal(t, 1, groups.calls)
	assert.Equal(t, "u1", groups.userID)
	require.Len(t, dispatch.emits, 1)
	env, ok := dispatch.emits[0].(response.ResponsePayload[groupmessaging.ActiveGroupsAckData])
	require.True(t, ok)
	assert.Equal(t, event.ListUserActiveGroupsAck, env.Event)
	assert.Equal(t, []string{"g1", "g2"}, env.Data.GroupIDs)
}

func TestHandle_EmptyList_EmitsEmptyArray(t *testing.T) {
	groups := &stubGroups{groupIDs: nil}
	dispatch := &stubDispatcher{}
	h := NewHandler(&stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}, groups, dispatch, &stubErrors{})

	err := h.handle(context.Background(), "sock-1", nil)
	require.NoError(t, err)
	require.Len(t, dispatch.emits, 1)
	env, ok := dispatch.emits[0].(response.ResponsePayload[groupmessaging.ActiveGroupsAckData])
	require.True(t, ok)
	assert.NotNil(t, env.Data.GroupIDs)
	assert.Empty(t, env.Data.GroupIDs)
}

func TestHandle_ServiceError_Propagates(t *testing.T) {
	wantErr := errors.New("upstream down")
	groups := &stubGroups{err: wantErr}
	dispatch := &stubDispatcher{}
	h := NewHandler(&stubSessions{
		ok:   true,
		data: socketsession.UserSessionData{UserID: "u1", DeviceID: "d1"},
	}, groups, dispatch, &stubErrors{})

	err := h.handle(context.Background(), "sock-1", nil)
	assert.ErrorIs(t, err, wantErr)
	assert.Empty(t, dispatch.emits)
}
