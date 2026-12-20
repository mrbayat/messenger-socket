package userprofilepictureevents_test

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/application/messaging/userprofilepictureevents"
	"socket-gateway-service/internal/domain/messaging"
)

// stubEvents records every use-case dispatch so tests can assert the
// decoded, transport-agnostic event the Handler hands over.
type stubEvents struct {
	uploaded []userprofilepictureevents.ProfilePictureEvent
	deleted  []userprofilepictureevents.ProfilePictureEvent
	err      error
}

func (s *stubEvents) OnUploaded(_ context.Context, evt userprofilepictureevents.ProfilePictureEvent) error {
	s.uploaded = append(s.uploaded, evt)
	return s.err
}

func (s *stubEvents) OnDeleted(_ context.Context, evt userprofilepictureevents.ProfilePictureEvent) error {
	s.deleted = append(s.deleted, evt)
	return s.err
}

// envelope builds the file-manager-service outbox wire format
// bit-for-bit: canonical envelope plus the aggregate metadata block
// the producer emits. The handler must tolerate (ignore) every
// metadata field and any extra data fields.
func envelope(action string, data map[string]any) []byte {
	raw, _ := json.Marshal(map[string]any{
		"id":        "019abcde-0000-7000-8000-000000000001",
		"action":    action,
		"data":      data,
		"timestamp": "2026-11-22T06:30:00Z",
		"metadata": map[string]any{
			"aggregateType": "user",
			"aggregateId":   "user-1",
			"actorId":       "user-1",
			"eventVersion":  1,
			"source":        "file-manager-service",
		},
	})
	return raw
}

// uploadedData is the full profile_picture.uploaded payload the
// producer sends. bucket/storageKey/size must be ignored, never
// surfaced.
func uploadedData() map[string]any {
	return map[string]any{
		"userId":     "user-1",
		"fileId":     "019abcde-0000-7000-8000-00000000f11e",
		"bucket":     "profile-pictures",
		"storageKey": "users/user-1/avatar.bin",
		"size":       2048,
	}
}

func TestHandler_Topic(t *testing.T) {
	h := userprofilepictureevents.NewHandler(&stubEvents{})
	assert.Equal(t, messaging.TopicUserProfilePictureEvents, h.Topic())
}

func TestHandler_Uploaded_DispatchesDecodedEvent(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	err := h.Handle(context.Background(), envelope(messaging.ActionProfilePictureUploaded, uploadedData()))
	require.NoError(t, err)

	require.Len(t, events.uploaded, 1)
	assert.Empty(t, events.deleted)
	evt := events.uploaded[0]
	assert.Equal(t, "019abcde-0000-7000-8000-000000000001", evt.EventID)
	assert.Equal(t, "user-1", evt.UserID)
	assert.Equal(t, "019abcde-0000-7000-8000-00000000f11e", evt.FileID)
	assert.Equal(t, time.Date(2026, 11, 22, 6, 30, 0, 0, time.UTC), evt.Timestamp)
}

func TestHandler_Deleted_DispatchesDecodedEvent(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	err := h.Handle(context.Background(), envelope(messaging.ActionProfilePictureDeleted, map[string]any{
		"userId": "user-1",
		"fileId": "019abcde-0000-7000-8000-00000000f11e",
	}))
	require.NoError(t, err)

	require.Len(t, events.deleted, 1)
	assert.Empty(t, events.uploaded)
	assert.Equal(t, "user-1", events.deleted[0].UserID)
	assert.Equal(t, "019abcde-0000-7000-8000-00000000f11e", events.deleted[0].FileID)
}

// Legacy producer format: data carries only userId and metadata is the
// old minimal {source} block. Events in this shape can still sit
// within topic retention, so they must keep dispatching — with an
// empty FileID, which is why FileID is never validated.
func TestHandler_LegacyEnvelope_StillDispatches(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	raw, err := json.Marshal(map[string]any{
		"id":        "legacy-event-id",
		"action":    messaging.ActionProfilePictureUploaded,
		"data":      map[string]any{"userId": "user-1"},
		"timestamp": "2026-11-22T06:30:00Z",
		"metadata":  map[string]any{"source": "file-manager-service"},
	})
	require.NoError(t, err)

	require.NoError(t, h.Handle(context.Background(), raw))
	require.Len(t, events.uploaded, 1)
	assert.Equal(t, "user-1", events.uploaded[0].UserID)
	assert.Empty(t, events.uploaded[0].FileID)
}

func TestHandler_MalformedJSON_SkippedWithoutError(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	require.NoError(t, h.Handle(context.Background(), []byte("{not json")))
	assert.Empty(t, events.uploaded)
	assert.Empty(t, events.deleted)
}

func TestHandler_MissingUserID_SkippedWithoutError(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	err := h.Handle(context.Background(), envelope(messaging.ActionProfilePictureUploaded, map[string]any{
		"fileId": "019abcde-0000-7000-8000-00000000f11e",
	}))
	require.NoError(t, err)
	assert.Empty(t, events.uploaded)
	assert.Empty(t, events.deleted)
}

func TestHandler_UnknownAction_SkippedWithoutError(t *testing.T) {
	events := &stubEvents{}
	h := userprofilepictureevents.NewHandler(events)

	err := h.Handle(context.Background(), envelope("profile_picture.future_action", uploadedData()))
	require.NoError(t, err)
	assert.Empty(t, events.uploaded)
	assert.Empty(t, events.deleted)
}

func TestHandler_UseCaseError_Propagates(t *testing.T) {
	for _, tc := range []struct {
		action string
		want   string
	}{
		{messaging.ActionProfilePictureUploaded, "handle uploaded"},
		{messaging.ActionProfilePictureDeleted, "handle deleted"},
	} {
		t.Run(tc.action, func(t *testing.T) {
			events := &stubEvents{err: assert.AnError}
			h := userprofilepictureevents.NewHandler(events)

			err := h.Handle(context.Background(), envelope(tc.action, uploadedData()))
			require.Error(t, err)
			assert.ErrorIs(t, err, assert.AnError)
			assert.Contains(t, err.Error(), tc.want)
		})
	}
}
