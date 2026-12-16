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
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
	"socket-gateway-service/internal/domain/routing"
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

func (s *stubMembers) ListUserGroups(context.Context, string) ([]group.UserGroup, error) {
	return []group.UserGroup{}, nil
}
func (s *stubMembers) GetUserGroupsVersion(context.Context, string) (string, error) {
	return "-", nil
}

func (s *stubMembers) ListUserActiveGroups(context.Context, string) ([]string, error) {
	return []string{}, nil
}

type stubDispatch struct {
	routeUserIDs      []string
	routeUserPayloads []any
}

func (s *stubDispatch) EmitLocal(context.Context, string, any) error { return nil }
func (s *stubDispatch) RouteToUser(_ context.Context, userID string, payload any) error {
	s.routeUserIDs = append(s.routeUserIDs, userID)
	s.routeUserPayloads = append(s.routeUserPayloads, payload)
	return nil
}
func (s *stubDispatch) RouteToUsers(context.Context, []string, any) error { return nil }
func (s *stubDispatch) RouteToDevice(context.Context, string, string, any) error {
	return nil
}
func (s *stubDispatch) Route(context.Context, routing.OutboundMessage) (routing.DeliveryOutcome, error) {
	return routing.DeliveryOutcome{}, nil
}

func testHandler(fanOut group.StateChangedFanOut) *groupevent.Handler {
	return groupevent.NewHandler(fanOut, &stubMembers{}, &stubDispatch{})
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
		"groupId":      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"maxMembers":   500,
		"memberIds":    []string{"u1", "u2", "u3"},
		"membersCount": 3,
		"ownerId":      "u1",
		"settings": map[string]any{
			"joinPolicy":        1,
			"editGroupSettings": false,
			"sendNewMessages":   true,
			"addOtherMembers":   false,
			"inviteViaLink":     false,
		},
	}
}

func deletedData() map[string]any {
	return map[string]any{
		"deletedBy":       "u1",
		"groupId":         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"memberIds":       []string{"u1", "u2", "u3"},
		"systemMessageId": "01a0811a-b2c3-785c-b88d-3acb78ac6666",
		"version":         "5c1f3a2a-b81d-11f1-9a3e-4d2c8e7f1a90",
	}
}

func memberAddedData() map[string]any {
	return map[string]any{
		"groupId": "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"addedBy": map[string]any{
			"userId":      "u1",
			"displayName": "Owner",
		},
		"role":            3,
		"hasReactivated":  false,
		"systemMessageId": "01a0811a-b2c3-785c-b88d-3acb78ac9999",
		"version":         "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
		"users": []map[string]any{
			{
				"userId":      "01a07ae6-118c-74fd-9071-0bcd2bcf717c",
				"displayName": "Alice",
			},
			{
				"userId":      "01a07ae6-118c-7f5d-ae42-242ee08de081",
				"displayName": "Bob",
			},
		},
		"settings": map[string]any{
			"joinPolicy":        1,
			"editGroupSettings": false,
			"sendNewMessages":   true,
			"addOtherMembers":   false,
			"inviteViaLink":     false,
		},
	}
}

func memberRemovedData() map[string]any {
	return map[string]any{
		"groupId":         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"removedBy":       "u1",
		"previousRole":    3,
		"systemMessageId": "01a0811a-b2c3-785c-b88d-3acb78ac8888",
		"userId":          "01a07ae6-118c-7f5d-ae42-242ee08de081",
		"version":         "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}
}

func memberLeftData() map[string]any {
	return map[string]any{
		"groupId":         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		"previousRole":    3,
		"systemMessageId": "01a0811a-b2c3-785c-b88d-3acb78ac7777",
		"userId":          "01a07ae6-118c-70a0-a9b7-47aa99985cc3",
		"version":         "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90",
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
	assert.Equal(t, messaging.GroupCreatedData{
		GroupID:      "01a0811a-a01a-785c-b88d-3acb78ac8578",
		MaxMembers:   500,
		MemberIDs:    []string{"u1", "u2", "u3"},
		MembersCount: 3,
		OwnerID:      "u1",
		Settings: messaging.GroupSettingsData{
			JoinPolicy:        1,
			EditGroupSettings: false,
			SendNewMessages:   true,
			AddOtherMembers:   false,
			InviteViaLink:     false,
		},
	}, data)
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
	assert.Equal(t, "01a0811a-b2c3-785c-b88d-3acb78ac6666", data.SystemMessageID)
	assert.Equal(t, "5c1f3a2a-b81d-11f1-9a3e-4d2c8e7f1a90", data.Version)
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
	assert.Contains(t, out, "01a0811a-a01a-785c-b88d-3acb78ac8578")
}

func TestHandler_Handle_GroupMemberAdded_FansOutYouWereAddedAndRemaining(t *testing.T) {
	added := []string{
		"01a07ae6-118c-74fd-9071-0bcd2bcf717c",
		"01a07ae6-118c-7f5d-ae42-242ee08de081",
	}
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", added[0], added[1], "u2"}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, memberAddedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, added, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereAdded, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouWereAddedData)
	require.True(t, ok)
	assert.Equal(t, group.YouWereAddedData{
		AddedBy: group.MemberAddedUser{UserID: "u1", DisplayName: "Owner"},
		GroupID: "01a0811a-a01a-785c-b88d-3acb78ac8578",
		Role:    3,
		Settings: group.SettingsData{
			JoinPolicy:        1,
			EditGroupSettings: false,
			SendNewMessages:   true,
			AddOtherMembers:   false,
			InviteViaLink:     false,
		},
		SystemMessageID: "01a0811a-b2c3-785c-b88d-3acb78ac9999",
		Version:         "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, personal)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberAdded, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberAddedData)
	require.True(t, ok)
	assert.Equal(t, group.MemberAddedData{
		AddedBy:         group.MemberAddedUser{UserID: "u1", DisplayName: "Owner"},
		GroupID:         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		SystemMessageID: "01a0811a-b2c3-785c-b88d-3acb78ac9999",
		Users: []group.MemberAddedUser{
			{UserID: added[0], DisplayName: "Alice"},
			{UserID: added[1], DisplayName: "Bob"},
		},
		Version: "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, roster)
}

func TestHandler_Handle_GroupMemberAdded_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberAdded, memberAddedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouWereAdded, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberAdded_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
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
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, memberRemovedData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{removed}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouWereRemoved, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouWereRemovedData)
	require.True(t, ok)
	assert.Equal(t, group.YouWereRemovedData{
		GroupID:         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		RemovedBy:       "u1",
		SystemMessageID: "01a0811a-b2c3-785c-b88d-3acb78ac8888",
		UserID:          removed,
		Version:         "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, personal)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberRemoved, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberRemovedData)
	require.True(t, ok)
	assert.Equal(t, group.MemberRemovedData{
		GroupID:         "01a0811a-a01a-785c-b88d-3acb78ac8578",
		RemovedBy:       "u1",
		SystemMessageID: "01a0811a-b2c3-785c-b88d-3acb78ac8888",
		UserID:          removed,
		Version:         "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, roster)
}

func TestHandler_Handle_GroupMemberRemoved_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRemoved, memberRemovedData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouWereRemoved, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberRemoved_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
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
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, memberLeftData())))
	require.Equal(t, []string{"01a0811a-a01a-785c-b88d-3acb78ac8578"}, members.calls)
	require.Len(t, fanOut.calls, 2)

	assert.Equal(t, []string{left}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.YouLeft, fanOut.calls[0].payload.Action)
	personal, ok := fanOut.calls[0].payload.Data.(group.YouLeftData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", personal.GroupID)
	assert.Equal(t, "01a0811a-b2c3-785c-b88d-3acb78ac7777", personal.SystemMessageID)

	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[1].memberIDs)
	assert.Equal(t, group.MemberLeft, fanOut.calls[1].payload.Action)
	roster, ok := fanOut.calls[1].payload.Data.(group.MemberLeftData)
	require.True(t, ok)
	assert.Equal(t, "01a0811a-a01a-785c-b88d-3acb78ac8578", roster.GroupID)
	assert.Equal(t, "01a0811a-b2c3-785c-b88d-3acb78ac7777", roster.SystemMessageID)
	assert.Equal(t, left, roster.UserID)
	assert.Equal(t, "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90", roster.Version)
}

func TestHandler_Handle_GroupMemberLeft_RosterLookupError_StillFansOutPersonal(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, memberLeftData())))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.YouLeft, fanOut.calls[0].payload.Action)
}

func TestHandler_Handle_GroupMemberLeft_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberLeft, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_left data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func ownershipTransferredData() map[string]any {
	return map[string]any{
		"groupId":              "a1b2c3d4-1111-4111-8111-111111111111",
		"previousOwnerId":      "c3d4e5f6-3333-4333-8333-333333333333",
		"newOwnerId":           "b2c3d4e5-2222-4222-8222-222222222222",
		"newOwnerPreviousRole": 3,
		"systemMessageId":      "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}
}

func TestHandler_Handle_GroupOwnershipTransferred_FansOutToAllMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{
		"c3d4e5f6-3333-4333-8333-333333333333",
		"b2c3d4e5-2222-4222-8222-222222222222",
		"u3",
	}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, ownershipTransferredData())))
	require.Equal(t, []string{"a1b2c3d4-1111-4111-8111-111111111111"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.ElementsMatch(t, []string{
		"c3d4e5f6-3333-4333-8333-333333333333",
		"b2c3d4e5-2222-4222-8222-222222222222",
		"u3",
	}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.OwnershipTransferred, fanOut.calls[0].payload.Action)
	got, ok := fanOut.calls[0].payload.Data.(group.OwnershipTransferredData)
	require.True(t, ok)
	assert.Equal(t, group.OwnershipTransferredData{
		GroupID:              "a1b2c3d4-1111-4111-8111-111111111111",
		PreviousOwnerID:      "c3d4e5f6-3333-4333-8333-333333333333",
		NewOwnerID:           "b2c3d4e5-2222-4222-8222-222222222222",
		NewOwnerPreviousRole: 3,
		SystemMessageID:      "5c1f3a23-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, got)
}

func TestHandler_Handle_GroupOwnershipTransferred_RosterLookupError_NoFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, ownershipTransferredData())))
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupOwnershipTransferred_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupOwnershipTransferred, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.ownership_transferred data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func memberRoleChangedData() map[string]any {
	return map[string]any{
		"groupId":         "a1b2c3d4-1111-4111-8111-111111111111",
		"userId":          "b2c3d4e5-2222-4222-8222-222222222222",
		"fromRole":        3,
		"toRole":          2,
		"systemMessageId": "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90",
	}
}

func TestHandler_Handle_GroupMemberRoleChanged_FansOutToAllMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{
		"b2c3d4e5-2222-4222-8222-222222222222",
		"u2",
		"u3",
	}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, memberRoleChangedData())))
	require.Equal(t, []string{"a1b2c3d4-1111-4111-8111-111111111111"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.ElementsMatch(t, []string{
		"b2c3d4e5-2222-4222-8222-222222222222",
		"u2",
		"u3",
	}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.MemberRoleChanged, fanOut.calls[0].payload.Action)
	got, ok := fanOut.calls[0].payload.Data.(group.MemberRoleChangedData)
	require.True(t, ok)
	assert.Equal(t, group.MemberRoleChangedData{
		GroupID:         "a1b2c3d4-1111-4111-8111-111111111111",
		UserID:          "b2c3d4e5-2222-4222-8222-222222222222",
		FromRole:        3,
		ToRole:          2,
		SystemMessageID: "5c1f3a24-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, got)
}

func TestHandler_Handle_GroupMemberRoleChanged_RosterLookupError_NoFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, memberRoleChangedData())))
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupMemberRoleChanged_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupMemberRoleChanged, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.member_role_changed data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func nameUpdatedData() map[string]any {
	return map[string]any{
		"groupId":         "a1b2c3d4-1111-4111-8111-111111111111",
		"systemMessageId": "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90",
		"updatedBy":       "u1",
	}
}

func TestHandler_Handle_GroupNameUpdated_FansOutToAllMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", "u2", "u3"}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupNameUpdated, nameUpdatedData())))
	require.Equal(t, []string{"a1b2c3d4-1111-4111-8111-111111111111"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.ElementsMatch(t, []string{"u1", "u2", "u3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.NameUpdated, fanOut.calls[0].payload.Action)
	got, ok := fanOut.calls[0].payload.Data.(group.NameUpdatedData)
	require.True(t, ok)
	assert.Equal(t, group.NameUpdatedData{
		GroupID:         "a1b2c3d4-1111-4111-8111-111111111111",
		SystemMessageID: "5c1f3a25-b81d-11f1-9a3e-4d2c8e7f1a90",
		UpdatedBy:       "u1",
	}, got)
}

func TestHandler_Handle_GroupNameUpdated_RosterLookupError_NoFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupNameUpdated, nameUpdatedData())))
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupNameUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupNameUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.name_updated data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func descriptionUpdatedData() map[string]any {
	return map[string]any{
		"groupId":         "a1b2c3d4-1111-4111-8111-111111111111",
		"systemMessageId": "5c1f3a26-b81d-11f1-9a3e-4d2c8e7f1a90",
		"updatedBy":       "u1",
	}
}

func TestHandler_Handle_GroupDescriptionUpdated_FansOutToAllMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", "u2"}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupDescriptionUpdated, descriptionUpdatedData())))
	require.Equal(t, []string{"a1b2c3d4-1111-4111-8111-111111111111"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.ElementsMatch(t, []string{"u1", "u2"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.DescriptionUpdated, fanOut.calls[0].payload.Action)
	got, ok := fanOut.calls[0].payload.Data.(group.DescriptionUpdatedData)
	require.True(t, ok)
	assert.Equal(t, group.DescriptionUpdatedData{
		GroupID:         "a1b2c3d4-1111-4111-8111-111111111111",
		SystemMessageID: "5c1f3a26-b81d-11f1-9a3e-4d2c8e7f1a90",
		UpdatedBy:       "u1",
	}, got)
}

func TestHandler_Handle_GroupDescriptionUpdated_RosterLookupError_NoFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupDescriptionUpdated, descriptionUpdatedData())))
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupDescriptionUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupDescriptionUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.description_updated data")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func settingsUpdatedData() map[string]any {
	return map[string]any{
		"groupId":         "a1b2c3d4-1111-4111-8111-111111111111",
		"systemMessageId": "5c1f3a2b-b81d-11f1-9a3e-4d2c8e7f1a90",
		"settings": map[string]any{
			"joinPolicy":        1,
			"editGroupSettings": false,
			"sendNewMessages":   true,
			"addOtherMembers":   false,
			"inviteViaLink":     false,
		},
	}
}

func TestHandler_Handle_GroupSettingsUpdated_FansOutToAllMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"u1", "u2", "u3"}}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, settingsUpdatedData())))
	require.Equal(t, []string{"a1b2c3d4-1111-4111-8111-111111111111"}, members.calls)
	require.Len(t, fanOut.calls, 1)
	assert.ElementsMatch(t, []string{"u1", "u2", "u3"}, fanOut.calls[0].memberIDs)
	assert.Equal(t, group.SettingsUpdated, fanOut.calls[0].payload.Action)
	got, ok := fanOut.calls[0].payload.Data.(group.SettingsUpdatedData)
	require.True(t, ok)
	assert.Equal(t, group.SettingsUpdatedData{
		GroupID: "a1b2c3d4-1111-4111-8111-111111111111",
		Settings: group.SettingsData{
			JoinPolicy:        1,
			EditGroupSettings: false,
			SendNewMessages:   true,
			AddOtherMembers:   false,
			InviteViaLink:     false,
		},
		SystemMessageID: "5c1f3a2b-b81d-11f1-9a3e-4d2c8e7f1a90",
	}, got)
}

func TestHandler_Handle_GroupSettingsUpdated_RosterLookupError_NoFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("roster unavailable")}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})

	require.NoError(t, h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, settingsUpdatedData())))
	assert.Empty(t, fanOut.calls)
}

func TestHandler_Handle_GroupSettingsUpdated_InvalidData_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{}
	h := groupevent.NewHandler(fanOut, members, &stubDispatch{})
	err := h.Handle(context.Background(), groupEnvelope(messaging.TypeGroupSettingsUpdated, "not-an-object"))
	require.Error(t, err)
	assert.Contains(t, err.Error(), "decode group.settings_updated data")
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

func TestHandle_ReceiptStatusRoutesToSender(t *testing.T) {
	fanOut := &stubFanOut{}
	dispatch := &stubDispatch{}
	h := groupevent.NewHandler(fanOut, &stubMembers{}, dispatch)
	raw := groupEnvelope(messaging.ActionGroupMessageReceiptStatus, map[string]any{
		"groupId": "g1", "messageId": "m1", "senderUserId": "u1",
		"status": messaging.ReceiptStatusDelivered, "expectedRecipientCount": 2,
	})
	require.NoError(t, h.Handle(context.Background(), raw))
	assert.Empty(t, fanOut.calls)
	require.Equal(t, []string{"u1"}, dispatch.routeUserIDs)
	require.Len(t, dispatch.routeUserPayloads, 1)

	encoded, err := json.Marshal(dispatch.routeUserPayloads[0])
	require.NoError(t, err)
	var got map[string]any
	require.NoError(t, json.Unmarshal(encoded, &got))
	assert.Equal(t, event.GroupMessageDeliveredSync, got["event"])
	data, ok := got["data"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "g1", data["groupId"])
	assert.Equal(t, "m1", data["messageId"])
	assert.EqualValues(t, messaging.ReceiptStatusDelivered, data["status"])
}
