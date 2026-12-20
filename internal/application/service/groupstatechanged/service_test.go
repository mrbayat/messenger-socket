package groupstatechanged_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/service/groupstatechanged"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
)

type stubDispatch struct {
	routeUsersErr error
	userIDs       []string
	payload       any
}

func (d *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (d *stubDispatch) RouteToUser(context.Context, string, any) error {
	return nil
}
func (d *stubDispatch) RouteToUsers(_ context.Context, userIDs []string, payload any) error {
	d.userIDs = append([]string(nil), userIDs...)
	d.payload = payload
	return d.routeUsersErr
}
func (d *stubDispatch) RouteToDevice(context.Context, string, string, any) error { return nil }
func (d *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func payloadJSON(t *testing.T, payload any) map[string]any {
	t.Helper()
	raw, err := json.Marshal(payload)
	require.NoError(t, err)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out))
	return out
}

func createdData() messaging.GroupCreatedData {
	return messaging.GroupCreatedData{
		GroupID:      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		MaxMembers:   200,
		MemberIDs:    []string{"u1", "u2", "u3"},
		MembersCount: 3,
		OwnerID:      "u1",
		Settings: messaging.GroupSettingsData{
			AddOtherMembers:   true,
			EditGroupSettings: false,
			InviteViaLink:     true,
			JoinPolicy:        1,
			SendNewMessages:   true,
		},
	}
}

func TestFanOut_RoutesMembersWithActionAndData(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := groupstatechanged.NewService(dispatch)
	data := createdData()

	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), data.MemberIDs, group.StateChangedPayload{
			Action: messaging.TypeGroupCreated,
			Data:   data,
		})
	})

	assert.Equal(t, []string{"u1", "u2", "u3"}, dispatch.userIDs)

	got := payloadJSON(t, dispatch.payload)
	assert.Equal(t, event.GroupStateChanged, got["event"])
	assert.Equal(t, "success", got["status"])
	inner, ok := got["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, messaging.TypeGroupCreated, inner["action"])
	payloadData, ok := inner["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", payloadData["groupId"])
	assert.Equal(t, float64(200), payloadData["maxMembers"])
	assert.Equal(t, float64(3), payloadData["membersCount"])
	assert.Equal(t, "u1", payloadData["ownerId"])
	assert.Equal(t, []any{"u1", "u2", "u3"}, payloadData["memberIds"])

	settings, ok := payloadData["settings"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, true, settings["addOtherMembers"])
	assert.Equal(t, false, settings["editGroupSettings"])
	assert.Equal(t, true, settings["inviteViaLink"])
	assert.Equal(t, float64(1), settings["joinPolicy"])
	assert.Equal(t, true, settings["sendNewMessages"])
}

func TestFanOut_DedupesAndSkipsEmptyMemberIDs(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := groupstatechanged.NewService(dispatch)

	svc.FanOut(context.Background(), []string{" ", "u1", "u1", "", "u2"}, group.StateChangedPayload{
		Action: messaging.TypeGroupCreated,
		Data:   createdData(),
	})

	assert.Equal(t, []string{"u1", "u2"}, dispatch.userIDs)
}

func TestFanOut_EmptyMembers_NoEmit(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := groupstatechanged.NewService(dispatch)
	svc.FanOut(context.Background(), nil, group.StateChangedPayload{
		Action: messaging.TypeGroupCreated,
		Data:   createdData(),
	})
	assert.Nil(t, dispatch.userIDs)
}

func TestFanOut_EmptyAction_NoEmit(t *testing.T) {
	dispatch := &stubDispatch{}
	svc := groupstatechanged.NewService(dispatch)
	svc.FanOut(context.Background(), []string{"u1"}, group.StateChangedPayload{
		Action: "  ",
		Data:   createdData(),
	})
	assert.Nil(t, dispatch.userIDs)
}

func TestFanOut_RouteError_DoesNotPanic(t *testing.T) {
	dispatch := &stubDispatch{routeUsersErr: errors.New("down")}
	svc := groupstatechanged.NewService(dispatch)
	require.NotPanics(t, func() {
		svc.FanOut(context.Background(), []string{"u1"}, group.StateChangedPayload{
			Action: messaging.TypeGroupCreated,
			Data:   createdData(),
		})
	})
	assert.Equal(t, []string{"u1"}, dispatch.userIDs)
}

var _ group.StateChangedFanOut = (*groupstatechanged.Service)(nil)
