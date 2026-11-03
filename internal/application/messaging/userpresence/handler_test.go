package userpresence_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userpresence"
	presencesubscribersvc "socket-gateway-service/internal/application/service/presencesubscriber"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/routing"
)

type stubDispatch struct {
	routeDeviceFn func(ctx context.Context, userID, deviceID string, payload any) error
	routeUsersFn  func(ctx context.Context, userIDs []string, payload any) error
	calls         [][2]string
	usersCalls    []struct {
		userIDs []string
		payload any
	}
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error {
	return nil
}
func (d *stubDispatch) RouteToUsers(ctx context.Context, userIDs []string, payload any) error {
	d.usersCalls = append(d.usersCalls, struct {
		userIDs []string
		payload any
	}{userIDs: append([]string(nil), userIDs...), payload: payload})
	if d.routeUsersFn != nil {
		return d.routeUsersFn(ctx, userIDs, payload)
	}
	return nil
}
func (d *stubDispatch) RouteToDevice(ctx context.Context, userID, deviceID string, payload any) error {
	d.calls = append(d.calls, [2]string{userID, deviceID})
	if d.routeDeviceFn != nil {
		return d.routeDeviceFn(ctx, userID, deviceID, payload)
	}
	return nil
}
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

type stubPresence struct {
	subsFn             func(ctx context.Context, watchedUserID string) ([]presencesubscribersvc.Subscriber, error)
	groupSubscribersFn func(ctx context.Context, groupIDs []string) (map[string][]string, error)
	groupSubCalls      int
	lastGroupIDs       []string
}

func (s *stubPresence) Subscribe(context.Context, string, string, string) error { return nil }
func (s *stubPresence) SubscribeGroup(context.Context, string, string) error   { return nil }
func (s *stubPresence) Unsubscribe(context.Context, string, string) error      { return nil }
func (s *stubPresence) UnsubscribeGroup(context.Context, string, string) error { return nil }
func (s *stubPresence) Subscribers(ctx context.Context, watchedUserID string) ([]presencesubscribersvc.Subscriber, error) {
	if s.subsFn != nil {
		return s.subsFn(ctx, watchedUserID)
	}
	return nil, nil
}
func (s *stubPresence) GroupSubscribers(ctx context.Context, groupIDs []string) (map[string][]string, error) {
	s.groupSubCalls++
	s.lastGroupIDs = append([]string(nil), groupIDs...)
	if s.groupSubscribersFn != nil {
		return s.groupSubscribersFn(ctx, groupIDs)
	}
	return map[string][]string{}, nil
}

type stubGroups struct {
	listFn func(ctx context.Context, userID string) ([]string, error)
	calls  int
	userID string
}

func (g *stubGroups) GetGroupInfo(context.Context, string) (group.Group, error) {
	return group.Group{}, errors.New("unused")
}
func (g *stubGroups) GetGroupMemberIDs(context.Context, string, string) ([]string, error) {
	return nil, errors.New("unused")
}
func (g *stubGroups) ListUserActiveGroups(ctx context.Context, userID string) ([]string, error) {
	g.calls++
	g.userID = userID
	if g.listFn != nil {
		return g.listFn(ctx, userID)
	}
	return nil, nil
}
func (g *stubGroups) IsUserInGroup(context.Context, string, string) (bool, error) {
	return false, errors.New("unused")
}

func presenceEnvelope(userID, status string, lastSeen int64) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":     "evt-1",
		"action": "presence",
		"data": map[string]any{
			"userId":     userID,
			"status":     status,
			"lastSeenAt": lastSeen,
		},
		"timestamp": "2024-01-01T00:00:00Z",
		"metadata":  map[string]any{"service": "presence"},
	})
	return raw
}

func newHandler(dispatch *stubDispatch, presence *stubPresence, groups *stubGroups) *userpresence.Handler {
	if dispatch == nil {
		dispatch = &stubDispatch{}
	}
	if presence == nil {
		presence = &stubPresence{}
	}
	if groups == nil {
		groups = &stubGroups{}
	}
	return userpresence.NewHandler(dispatch, presence, groups, "presence.user")
}

func TestHandler_Subject(t *testing.T) {
	h := newHandler(nil, nil, nil)
	assert.Equal(t, "presence.user", h.Subject())
}

func TestHandler_Handle_MalformedJSON_ReturnsError(t *testing.T) {
	h := newHandler(nil, nil, nil)
	err := h.Handle(context.Background(), "presence.user", []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
}

func TestHandler_Handle_EmptyUserID_ReturnsError(t *testing.T) {
	h := newHandler(nil, nil, nil)
	err := h.Handle(context.Background(), "presence.user", presenceEnvelope("", "ONLINE", 0))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "userId is required")
}

func TestHandler_Handle_UnknownStatus_ReturnsError(t *testing.T) {
	h := newHandler(nil, nil, nil)
	err := h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "AWAY", 0))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "unknown status")
}

func TestHandler_Handle_NoSubscribers_ReturnsNil(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{subsFn: func(_ context.Context, watched string) ([]presencesubscribersvc.Subscriber, error) {
		assert.Equal(t, "u1", watched)
		return nil, nil
	}}
	h := newHandler(dispatch, presence, nil)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 0)))
	assert.Empty(t, dispatch.calls)
}

func TestHandler_Handle_SubscribersLookupError_ReturnsNil(t *testing.T) {
	dispatch := &stubDispatch{}
	presence := &stubPresence{subsFn: func(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
		return nil, errors.New("redis down")
	}}
	h := newHandler(dispatch, presence, nil)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "OFFLINE", 123)))
	assert.Empty(t, dispatch.calls)
}

func TestHandler_Handle_FansOutToEachSubscriber_ContinuesOnRouteError(t *testing.T) {
	dispatch := &stubDispatch{routeDeviceFn: func(_ context.Context, userID, deviceID string, _ any) error {
		if deviceID == "d1" {
			return errors.New("route fail")
		}
		return nil
	}}
	presence := &stubPresence{subsFn: func(context.Context, string) ([]presencesubscribersvc.Subscriber, error) {
		return []presencesubscribersvc.Subscriber{
			{UserID: "s1", DeviceID: "d1"},
			{UserID: "s2", DeviceID: "d2"},
		}, nil
	}}
	h := newHandler(dispatch, presence, nil)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 99)))
	assert.Equal(t, [][2]string{{"s1", "d1"}, {"s2", "d2"}}, dispatch.calls)
}

func TestHandler_HandleGroup_ListError_ReturnsNil(t *testing.T) {
	groups := &stubGroups{listFn: func(context.Context, string) ([]string, error) {
		return nil, errors.New("redis down")
	}}
	h := newHandler(nil, nil, groups)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "OFFLINE", 1)))
	assert.Equal(t, 1, groups.calls)
}

func TestHandler_HandleGroup_RoutesMembersOnlinePerGroup(t *testing.T) {
	dispatch := &stubDispatch{}
	groups := &stubGroups{listFn: func(context.Context, string) ([]string, error) {
		return []string{"g1", "g2"}, nil
	}}
	presence := &stubPresence{groupSubscribersFn: func(_ context.Context, groupIDs []string) (map[string][]string, error) {
		assert.Equal(t, []string{"g1", "g2"}, groupIDs)
		return map[string][]string{
			"g1": {"u1", "u2", "u2"}, // self + dup → only u2
			"g2": {"u3", "u4"},
		}, nil
	}}
	h := newHandler(dispatch, presence, groups)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 0)))
	assert.Equal(t, 1, presence.groupSubCalls)
	require.Len(t, dispatch.usersCalls, 2)

	byGroup := map[string][]string{}
	for _, c := range dispatch.usersCalls {
		raw, err := json.Marshal(c.payload)
		require.NoError(t, err)
		var env struct {
			Event string `json:"event"`
			Data  struct {
				GroupID string `json:"groupId"`
				Status  string `json:"status"`
			} `json:"data"`
		}
		require.NoError(t, json.Unmarshal(raw, &env))
		assert.Equal(t, "group:presence:update", env.Event)
		assert.Equal(t, "ONLINE", env.Data.Status)
		byGroup[env.Data.GroupID] = c.userIDs
	}
	assert.Equal(t, []string{"u2"}, byGroup["g1"])
	assert.ElementsMatch(t, []string{"u3", "u4"}, byGroup["g2"])
}

func TestHandler_HandleGroup_OfflineStatus(t *testing.T) {
	dispatch := &stubDispatch{}
	groups := &stubGroups{listFn: func(context.Context, string) ([]string, error) {
		return []string{"g1"}, nil
	}}
	presence := &stubPresence{groupSubscribersFn: func(context.Context, []string) (map[string][]string, error) {
		return map[string][]string{"g1": {"u2"}}, nil
	}}
	h := newHandler(dispatch, presence, groups)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "OFFLINE", 99)))
	require.Len(t, dispatch.usersCalls, 1)
	raw, err := json.Marshal(dispatch.usersCalls[0].payload)
	require.NoError(t, err)
	assert.Contains(t, string(raw), `"status":"OFFLINE"`)
	assert.Contains(t, string(raw), `"groupId":"g1"`)
}

func TestHandler_HandleGroup_GroupSubscribersError_ReturnsNil(t *testing.T) {
	groups := &stubGroups{listFn: func(context.Context, string) ([]string, error) {
		return []string{"g1"}, nil
	}}
	presence := &stubPresence{groupSubscribersFn: func(context.Context, []string) (map[string][]string, error) {
		return nil, errors.New("redis down")
	}}
	dispatch := &stubDispatch{}
	h := newHandler(dispatch, presence, groups)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 0)))
	assert.Equal(t, 1, presence.groupSubCalls)
	assert.Empty(t, dispatch.usersCalls)
}

func TestHandler_HandleGroup_OnlySelfSubscriber_SkipsRoute(t *testing.T) {
	dispatch := &stubDispatch{}
	groups := &stubGroups{listFn: func(context.Context, string) ([]string, error) {
		return []string{"g1"}, nil
	}}
	presence := &stubPresence{groupSubscribersFn: func(context.Context, []string) (map[string][]string, error) {
		return map[string][]string{"g1": {"u1"}}, nil
	}}
	h := newHandler(dispatch, presence, groups)
	require.NoError(t, h.Handle(context.Background(), "presence.user", presenceEnvelope("u1", "ONLINE", 0)))
	assert.Empty(t, dispatch.usersCalls)
}
