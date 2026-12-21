package groupavatarevents_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/groupavatarevents"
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

// envelope builds the file-manager-service outbox wire format
// bit-for-bit: canonical envelope plus the aggregate metadata block the
// producer emits. The handler must tolerate (ignore) every metadata
// field and any extra data fields.
func envelope(action string, data map[string]any) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":        "019abcde-0000-7000-8000-000000000001",
		"action":    action,
		"data":      data,
		"timestamp": "2026-12-21T06:30:00Z",
		"metadata": map[string]any{
			"aggregateType": "group",
			"aggregateId":   "group-1",
			"actorId":       "user-9",
			"eventVersion":  1,
			"source":        "file-manager-service",
		},
	})
	return raw
}

// updatedData is the full group_avatar.updated payload the producer
// sends. bucket/storageKey/size must be ignored, never surfaced.
func updatedData() map[string]any {
	return map[string]any{
		"groupId":         "group-1",
		"fileId":          "019abcde-0000-7000-8000-00000000f11e",
		"bucket":          "group-profile-pictures",
		"storageKey":      "groups/group-1/avatar.bin",
		"size":            2048,
		"updatedBy":       "user-9",
		"systemMessageId": updatedSysID,
	}
}

// TIMEUUIDs as the producer derives them (version 1).
const (
	updatedSysID = "5085729e-fd46-11f1-bb85-89751dbc2e6d"
	deletedSysID = "50bd176c-fd46-11f1-9fd6-cd8eb29350ae"
)

func TestHandler_Topic(t *testing.T) {
	h := groupavatarevents.NewHandler(&stubFanOut{}, &stubMembers{})
	assert.Equal(t, messaging.TopicGroupProfilePictureEvents, h.Topic())
	assert.Equal(t, "group.profile-picture.events", h.Topic())
}

func TestHandler_Updated_FansOutToActiveMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"user-1", "user-2", "user-3"}}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarUpdated, updatedData()))
	require.NoError(t, err)

	assert.Equal(t, []string{"group-1"}, members.calls, "roster loaded for the event's group")
	require.Len(t, fanOut.calls, 1)
	call := fanOut.calls[0]
	assert.Equal(t, []string{"user-1", "user-2", "user-3"}, call.memberIDs)
	assert.Equal(t, group.AvatarUpdated, call.payload.Action)
	assert.Equal(t, group.AvatarUpdatedData{GroupID: "group-1", UpdatedBy: "user-9", SystemMessageID: updatedSysID}, call.payload.Data,
		"groupId and the acting user travel; fileId and storage fields never surface on the socket payload")
}

func TestHandler_Deleted_FansOutToActiveMembers(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"user-1", "user-2"}}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarDeleted, map[string]any{
		"groupId":         "group-1",
		"fileId":          "019abcde-0000-7000-8000-00000000dead",
		"deletedBy":       "user-9",
		"systemMessageId": deletedSysID,
	}))
	require.NoError(t, err)

	require.Len(t, fanOut.calls, 1)
	call := fanOut.calls[0]
	assert.Equal(t, []string{"user-1", "user-2"}, call.memberIDs)
	assert.Equal(t, group.AvatarDeleted, call.payload.Action)
	assert.Equal(t, group.AvatarDeletedData{GroupID: "group-1", DeletedBy: "user-9", SystemMessageID: deletedSysID}, call.payload.Data)
}

// The shared socket event wire shape: group:state:changed with
// {action, data} — asserted on the JSON level so the client contract
// is pinned, not just Go struct equality.
func TestHandler_Updated_PayloadWireShape(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupavatarevents.NewHandler(fanOut, &stubMembers{ids: []string{"user-1"}})

	require.NoError(t, h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarUpdated, updatedData())))
	require.Len(t, fanOut.calls, 1)

	raw, err := json.Marshal(fanOut.calls[0].payload)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"action": "group.avatar_updated",
		"data": {"groupId": "group-1", "updatedBy": "user-9", "systemMessageId": "`+updatedSysID+`"}
	}`, string(raw))
}

func TestHandler_Deleted_PayloadWireShape(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupavatarevents.NewHandler(fanOut, &stubMembers{ids: []string{"user-1"}})

	require.NoError(t, h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarDeleted, map[string]any{
		"groupId":         "group-1",
		"fileId":          "019abcde-0000-7000-8000-00000000dead",
		"deletedBy":       "user-9",
		"systemMessageId": deletedSysID,
	})))
	require.Len(t, fanOut.calls, 1)

	raw, err := json.Marshal(fanOut.calls[0].payload)
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"action": "group.avatar_deleted",
		"data": {"groupId": "group-1", "deletedBy": "user-9", "systemMessageId": "`+deletedSysID+`"}
	}`, string(raw))
}

// Events produced before file-manager added the actor and
// systemMessageId still fan out; those fields are simply empty on the
// socket payload.
func TestHandler_EventWithoutActor_FansOutWithEmptyActor(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupavatarevents.NewHandler(fanOut, &stubMembers{ids: []string{"user-1"}})

	require.NoError(t, h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarUpdated, map[string]any{
		"groupId": "group-1",
		"fileId":  "019abcde-0000-7000-8000-00000000f11e",
	})))
	require.Len(t, fanOut.calls, 1)
	assert.Equal(t, group.AvatarUpdatedData{GroupID: "group-1"}, fanOut.calls[0].payload.Data)
}

func TestHandler_MalformedEnvelope_ReturnsError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"user-1"}}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), []byte(`{"id": `))
	require.Error(t, err, "decode failures surface to the runner, same as groupevent")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_MissingGroupID_SkipsWithoutError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"user-1"}}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarUpdated, map[string]any{
		"fileId": "019abcde-0000-7000-8000-00000000f11e",
	}))
	require.NoError(t, err, "poison message must not be reprocessed")
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls)
}

func TestHandler_UnknownAction_SkipsWithoutError(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{ids: []string{"user-1"}}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), envelope("group_avatar.rotated", map[string]any{
		"groupId": "group-1",
	}))
	require.NoError(t, err)
	assert.Empty(t, fanOut.calls)
	assert.Empty(t, members.calls, "roster never loaded for unknown actions")
}

func TestHandler_RosterFailure_IsSwallowed(t *testing.T) {
	fanOut := &stubFanOut{}
	members := &stubMembers{err: errors.New("redis down")}
	h := groupavatarevents.NewHandler(fanOut, members)

	err := h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarUpdated, updatedData()))
	require.NoError(t, err, "fan-out is best-effort; the offset must commit")
	assert.Empty(t, fanOut.calls)
}

func TestHandler_EmptyRoster_SkipsFanOut(t *testing.T) {
	fanOut := &stubFanOut{}
	h := groupavatarevents.NewHandler(fanOut, &stubMembers{ids: nil})

	err := h.Handle(context.Background(), envelope(messaging.ActionGroupAvatarDeleted, map[string]any{
		"groupId": "group-1",
		"fileId":  "f-1",
	}))
	require.NoError(t, err)
	assert.Empty(t, fanOut.calls)
}
