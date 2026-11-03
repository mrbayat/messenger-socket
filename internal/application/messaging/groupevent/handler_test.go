package groupevent_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/groupevent"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
)

type stubFanOut struct {
	calls []fanOutCall
}

type fanOutCall struct {
	memberIDs []string
	payload   group.StateChangedPayload
}

func (s *stubFanOut) FanOut(_ context.Context, memberIDs []string, payload group.StateChangedPayload) {
	s.calls = append(s.calls, fanOutCall{
		memberIDs: append([]string(nil), memberIDs...),
		payload:   payload,
	})
}

type stubMembers struct {
	ids   []string
	err   error
	calls []string
}

func (s *stubMembers) GetGroupInfo(context.Context, string) (group.Group, error) {
	return group.Group{}, nil
}

func (s *stubMembers) GetGroupMemberIDs(_ context.Context, groupID, excludeUserID string) ([]string, error) {
	s.calls = append(s.calls, groupID)
	if s.err != nil {
		return nil, s.err
	}
	out := make([]string, 0, len(s.ids))
	for _, id := range s.ids {
		if excludeUserID != "" && id == excludeUserID {
			continue
		}
		out = append(out, id)
	}
	return out, nil
}

func (s *stubMembers) ListUserActiveGroups(context.Context, string) ([]string, error) {
	return []string{}, nil
}

func (s *stubMembers) IsUserInGroup(context.Context, string, string) (bool, error) {
	return false, nil
}

func testHandler(fanOut group.StateChangedFanOut) *groupevent.Handler {
	return groupevent.NewHandler(fanOut, &stubMembers{})
}

func captureLogs(t *testing.T) *logBuffer {
	t.Helper()
	buf := &logBuffer{}
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(prev) })
	return buf
}

type logBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *logBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func groupEnvelope(action string, data any) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":        "evt-1",
		"action":    action,
		"data":      data,
		"timestamp": time.Date(2026, 9, 8, 12, 0, 0, 0, time.UTC).Format(time.RFC3339),
		"metadata": map[string]any{
			"service": "group-service",
		},
	})
	return raw
}

func createdData() map[string]any {
	return map[string]any{
		"description":  "apto",
		"groupId":      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"maxMembers":   200,
		"memberIds":    []string{"u1", "u2", "u3"},
		"membersCount": 3,
		"name":         "bene",
		"ownerId":      "u1",
		"version":      1,
	}
}

func deletedData() map[string]any {
	return map[string]any{
		"deletedBy": "u1",
		"groupId":   "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"memberIds": []string{"u1", "u2", "u3"},
		"version":   12,
	}
}

func updatedData() map[string]any {
	return map[string]any{
		"description": "vinculuma1",
		"groupId":     "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"name":        "aperiam",
		"version":     4,
	}
}

func settingsUpdatedData() map[string]any {
	return map[string]any{
		"addOtherMembers":   true,
		"editGroupSettings": false,
		"groupId":           "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"inviteViaLink":     false,
		"joinPolicy":        2,
		"sendNewMessages":   false,
		"version":           7,
	}
}

func memberAddedData() map[string]any {
	return map[string]any{
		"groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"role":    3,
		"userIds": []string{
			"01a07ae6-118c-74fd-9071-0bcd2bcf717c",
			"01a07ae6-118c-7f5d-ae42-242ee08de081",
		},
		"version": 8,
	}
}

func memberRemovedData() map[string]any {
	return map[string]any{
		"groupId":      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"previousRole": 3,
		"userId":       "01a07ae6-118c-7f5d-ae42-242ee08de081",
		"version":      10,
	}
}

func memberLeftData() map[string]any {
	return map[string]any{
		"groupId":      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"previousRole": 3,
		"userId":       "01a07ae6-118c-70a0-a9b7-47aa99985cc3",
		"version":      11,
	}
}

func memberRoleChangedData() map[string]any {
	return map[string]any{
		"fromRole": 3,
		"groupId":  "01a08105-17fe-7b71-9340-1eba4bb3b4d0",
		"toRole":   2,
		"userId":   "01a07ae6-118c-7107-8cf8-b4cc931afe4a",
		"version":  2,
	}
}

func ownershipTransferredData() map[string]any {
	return map[string]any{
		"groupId":              "01a080ce-e6ee-7900-8b13-13e189416e23",
		"newOwnerId":           "01a07ae6-118c-70a0-a9b7-47aa99985cc3",
		"newOwnerPreviousRole": 3,
		"previousOwnerId":      "01a03f34-badc-73bd-8651-1e512a76d417",
		"version":              2,
	}
}

func TestHandler_Topic(t *testing.T) {
	h := testHandler(&stubFanOut{})
	assert.Equal(t, messaging.TopicGroupEvents, h.Topic())
}

func TestHandler_Handle_GroupCreated_DelegatesToFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, createdData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"u1", "u2", "u3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, messaging.TypeGroupCreated, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(messaging.GroupCreatedData)
	require.True(t, ok)
	assert.Equal(t, "bene", data.Name)
	assert.Equal(t, "apto", data.Description)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
	assert.Equal(t, 200, data.MaxMembers)
	assert.Equal(t, 3, data.MembersCount)
	assert.Equal(t, "u1", data.OwnerID)
	assert.Equal(t, []string{"u1", "u2", "u3"}, data.MemberIDs)
	assert.Equal(t, 1, data.Version)
}

func TestHandler_Handle_GroupDeleted_DelegatesToFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupDeleted, deletedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"u1", "u2", "u3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, messaging.TypeGroupDeleted, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.DeletedData)
	require.True(t, ok)
	assert.Equal(t, "u1", data.DeletedBy)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
	assert.Equal(t, 12, data.Version)
}

func TestHandler_Handle_GroupDeleted_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupDeleted, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.deleted data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupCreated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.created data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_KnownAction_LogsAndReturnsNil(t *testing.T) {
	logs := captureLogs(t)
	h := testHandler(&stubFanOut{})

	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, createdData()))
	require.NoError(t, err)

	out := logs.String()
	assert.Contains(t, out, "Kafka group event received")
	assert.Contains(t, out, "event.action=group.created")
	assert.Contains(t, out, "event.known_action=true")
	assert.Contains(t, out, "bene")
}

func TestHandler_Handle_GroupUpdated_FansOutToRoster(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupUpdated, updatedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"u1", "u2"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, messaging.TypeGroupUpdated, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(messaging.GroupUpdatedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
	assert.Equal(t, "aperiam", data.Name)
	assert.Equal(t, "vinculuma1", data.Description)
	assert.Equal(t, 4, data.Version)
}

func TestHandler_Handle_GroupUpdated_MemberLookupError_SkipsFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupUpdated, updatedData())))
	assert.Empty(t, fanOut.calls)
	assert.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
}

func TestHandler_Handle_GroupUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.updated data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupSettingsUpdated_FansOutToRoster(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, settingsUpdatedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"u1", "u2"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, messaging.TypeGroupSettingsUpdated, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(messaging.GroupSettingsUpdatedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
	assert.Equal(t, 7, data.Version)
	assert.Equal(t, 2, data.JoinPolicy)
	assert.True(t, data.AddOtherMembers)
	assert.False(t, data.EditGroupSettings)
	assert.False(t, data.InviteViaLink)
	assert.False(t, data.SendNewMessages)
}

func TestHandler_Handle_GroupSettingsUpdated_MemberLookupError_SkipsFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, settingsUpdatedData())))
	assert.Empty(t, fanOut.calls)
	assert.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
}

func TestHandler_Handle_GroupSettingsUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.settings_updated data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupMemberAdded_FansOutYouWereAddedAndRemaining(t *testing.T) {
	added := []string{
		"01a07ae6-118c-74fd-9071-0bcd2bcf717c",
		"01a07ae6-118c-7f5d-ae42-242ee08de081",
	}
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", added[0], added[1], "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, memberAddedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, added, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereAdded, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouWereAddedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", personal.GroupID)
	assert.Equal(t, 8, personal.Version)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberAdded, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberAddedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", roster.GroupID)
	assert.Equal(t, added, roster.UserIDs)
	assert.Equal(t, 8, roster.Version)
}

func TestHandler_Handle_GroupMemberAdded_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, memberAddedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouWereAdded, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberAdded_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_added data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupMemberRemoved_FansOutYouWereRemovedAndRemaining(t *testing.T) {
	removed := "01a07ae6-118c-7f5d-ae42-242ee08de081"
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", removed, "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, memberRemovedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{removed}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereRemoved, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouWereRemovedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", personal.GroupID)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberRemoved, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberRemovedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", roster.GroupID)
	assert.Equal(t, removed, roster.UserID)
	assert.Equal(t, 10, roster.Version)
}

func TestHandler_Handle_GroupMemberRemoved_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, memberRemovedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouWereRemoved, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberRemoved_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_removed data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupMemberLeft_FansOutYouLeftAndRemaining(t *testing.T) {
	left := "01a07ae6-118c-70a0-a9b7-47aa99985cc3"
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", left, "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, memberLeftData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{left}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouLeft, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouLeftData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", personal.GroupID)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberLeft, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberLeftData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", roster.GroupID)
	assert.Equal(t, left, roster.UserID)
	assert.Equal(t, 11, roster.Version)
}

func TestHandler_Handle_GroupMemberLeft_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, memberLeftData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouLeft, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberLeft_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_left data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupMemberRoleChanged_FansOutYourRoleChangedAndRemaining(t *testing.T) {
	affected := "01a07ae6-118c-7107-8cf8-b4cc931afe4a"
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", affected, "u2"}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, memberRoleChangedData())))
	require.Equal(t, []string{"01a08105-17fe-7b71-9340-1eba4bb3b4d0"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{affected}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YourRoleChanged, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YourRoleChangedData)
	require.True(t, ok)
	assert.Equal(t, "01a08105-17fe-7b71-9340-1eba4bb3b4d0", personal.GroupID)
	assert.Equal(t, 3, personal.FromRole)
	assert.Equal(t, 2, personal.ToRole)
	assert.Equal(t, 2, personal.Version)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberRoleChanged, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberRoleChangedData)
	require.True(t, ok)
	assert.Equal(t, "01a08105-17fe-7b71-9340-1eba4bb3b4d0", roster.GroupID)
	assert.Equal(t, affected, roster.UserID)
	assert.Equal(t, 3, roster.FromRole)
	assert.Equal(t, 2, roster.ToRole)
	assert.Equal(t, 2, roster.Version)
}

func TestHandler_Handle_GroupMemberRoleChanged_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, memberRoleChangedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YourRoleChanged, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberRoleChanged_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_role_changed data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_GroupOwnershipTransferred_FansOutYouBecameOwnerAndRemaining(t *testing.T) {
	newOwner := "01a07ae6-118c-70a0-a9b7-47aa99985cc3"
	previousOwner := "01a03f34-badc-73bd-8651-1e512a76d417"
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", newOwner, previousOwner}}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, ownershipTransferredData())))
	require.Equal(t, []string{"01a080ce-e6ee-7900-8b13-13e189416e23"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{newOwner}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouBecameOwner, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupOwnershipTransferred, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouBecameOwnerData)
	require.True(t, ok)
	assert.Equal(t, "01a080ce-e6ee-7900-8b13-13e189416e23", personal.GroupID)
	assert.Equal(t, 2, personal.Version)

	assert.ElementsMatch(t, []string{"u1", previousOwner}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.OwnershipTransferred, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.OwnershipTransferredData)
	require.True(t, ok)
	assert.Equal(t, "01a080ce-e6ee-7900-8b13-13e189416e23", roster.GroupID)
	assert.Equal(t, newOwner, roster.NewOwnerID)
	assert.Equal(t, previousOwner, roster.PreviousOwnerID)
	assert.Equal(t, 2, roster.Version)
}

func TestHandler_Handle_GroupOwnershipTransferred_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, ownershipTransferredData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouBecameOwner, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupOwnershipTransferred_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.ownership_transferred data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_Handle_UnknownAction_StillLogs(t *testing.T) {
	logs := captureLogs(t)
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), groupEnvelope("group.unknown", map[string]any{})))
	out := logs.String()
	assert.Contains(t, out, "Kafka group event received")
	assert.Contains(t, out, "event.action=group.unknown")
	assert.Contains(t, out, "event.known_action=false")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_EmptyAction_WarnsAndContinues(t *testing.T) {
	logs := captureLogs(t)
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), groupEnvelope("", map[string]any{"foo": "bar"})))
	assert.Contains(t, logs.String(), "Kafka group event has empty action")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_MalformedJSON_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := testHandler(fanOut)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
	assert.Empty(t, fanOut.calls)
}
