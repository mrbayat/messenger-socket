package groupevent_test

import (
	"bytes"
	"context"
	"encoding/json"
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
		"maxMembers":   200,
		"memberIds":    []string{"u1", "u2", "u3"},
		"membersCount": 3,
		"name":         "bene",
		"ownerId":      "u1",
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
	h := groupevent.NewHandler(&stubFanOut{})
	assert.Equal(t, messaging.TopicGroupEvents, h.Topic())
}

func TestHandler_Handle_GroupCreated_DelegatesToFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, createdData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"u1", "u2", "u3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, messaging.TypeGroupCreated, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(messaging.GroupCreatedData)
	require.True(t, ok)
	assert.Equal(t, "bene", data.Name)
	assert.Equal(t, "apto", data.Description)
	assert.Equal(t, 200, data.MaxMembers)
	assert.Equal(t, 3, data.MembersCount)
	assert.Equal(t, "u1", data.OwnerID)
	assert.Equal(t, []string{"u1", "u2", "u3"}, data.MemberIDs)
}

func TestHandler_Handle_GroupCreated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.created data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_KnownAction_LogsAndReturnsNil(t *testing.T) {
	logs := captureLogs(t)
	h := groupevent.NewHandler(&stubFanOut{})

	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupCreated, createdData()))
	require.NoError(t, err)

	out := logs.String()
	assert.Contains(t, out, "Kafka group event received")
	assert.Contains(t, out, "event.action=group.created")
	assert.Contains(t, out, "event.known_action=true")
	assert.Contains(t, out, "bene")
}

func TestHandler_Handle_GroupUpdated_DecodesAndDoesNotFanOut(t *testing.T) {
	logs := captureLogs(t)
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupUpdated, updatedData())))
	assert.Empty(t, fanOut.calls)

	out := logs.String()
	assert.Contains(t, out, "Kafka group.updated decoded; socket fan-out deferred")
	assert.Contains(t, out, "group_id=01a0811a-a01a-785c-b88d-3acb78ac8578")
	assert.Contains(t, out, "group_name=aperiam")
	assert.Contains(t, out, "group_version=4")
	assert.Contains(t, out, "group_description=vinculuma1")
}

func TestHandler_Handle_GroupUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.updated data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupSettingsUpdated_DecodesAndDoesNotFanOut(t *testing.T) {
	logs := captureLogs(t)
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, settingsUpdatedData())))
	assert.Empty(t, fanOut.calls)

	out := logs.String()
	assert.Contains(t, out, "Kafka group.settings_updated decoded; socket fan-out deferred")
	assert.Contains(t, out, "group_id=01a0811a-a01a-785c-b88d-3acb78ac8578")
	assert.Contains(t, out, "group_version=7")
	assert.Contains(t, out, "join_policy=2")
	assert.Contains(t, out, "add_other_members=true")
	assert.Contains(t, out, "edit_group_settings=false")
	assert.Contains(t, out, "invite_via_link=false")
	assert.Contains(t, out, "send_new_messages=false")
}

func TestHandler_Handle_GroupSettingsUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.settings_updated data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupMemberAdded_FansOutYouWereAdded(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, memberAddedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{
		"01a07ae6-118c-74fd-9071-0bcd2bcf717c",
		"01a07ae6-118c-7f5d-ae42-242ee08de081",
	}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereAdded, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupMemberAdded, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.YouWereAddedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
	assert.Equal(t, 8, data.Version)
}

func TestHandler_Handle_GroupMemberAdded_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_added data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupMemberRemoved_FansOutYouWereRemoved(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, memberRemovedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"01a07ae6-118c-7f5d-ae42-242ee08de081"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereRemoved, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupMemberRemoved, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.YouWereRemovedData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
}

func TestHandler_Handle_GroupMemberRemoved_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_removed data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupMemberLeft_FansOutYouLeft(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, memberLeftData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"01a07ae6-118c-70a0-a9b7-47aa99985cc3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouLeft, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupMemberLeft, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.YouLeftData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", data.GroupID)
}

func TestHandler_Handle_GroupMemberLeft_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_left data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupMemberRoleChanged_FansOutYourRoleChanged(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, memberRoleChangedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"01a07ae6-118c-7107-8cf8-b4cc931afe4a"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YourRoleChanged, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupMemberRoleChanged, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.YourRoleChangedData)
	require.True(t, ok)
	assert.Equal(t, "01a08105-17fe-7b71-9340-1eba4bb3b4d0", data.GroupID)
	assert.Equal(t, 3, data.FromRole)
	assert.Equal(t, 2, data.ToRole)
	assert.Equal(t, 2, data.Version)
}

func TestHandler_Handle_GroupMemberRoleChanged_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_role_changed data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupOwnershipTransferred_FansOutYouBecameOwner(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, ownershipTransferredData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, []string{"01a07ae6-118c-70a0-a9b7-47aa99985cc3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouBecameOwner, fanOut.calls[0].payload.Action)
	assert.NotEqual(t, messaging.TypeGroupOwnershipTransferred, fanOut.calls[0].payload.Action)

	data, ok := fanOut.calls[0].payload.Data.(group.YouBecameOwnerData)
	require.True(t, ok)
	assert.Equal(t, "01a080ce-e6ee-7900-8b13-13e189416e23", data.GroupID)
	assert.Equal(t, 2, data.Version)
}

func TestHandler_Handle_GroupOwnershipTransferred_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.ownership_transferred data")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_UnknownAction_StillLogs(t *testing.T) {
	logs := captureLogs(t)
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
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
	h := groupevent.NewHandler(fanOut)
	require.NoError(t, h.Handle(context.Background(), groupEnvelope("", map[string]any{"foo": "bar"})))
	assert.Contains(t, logs.String(), "Kafka group event has empty action")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_MalformedJSON_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupevent.NewHandler(fanOut)
	err := h.Handle(context.Background(), []byte("not-json"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode envelope")
	assert.Empty(t, fanOut.calls)
}
