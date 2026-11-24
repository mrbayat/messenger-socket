package groupmessaging_test

import (
	"encoding/base64"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/groupmessaging"
)

const (
	validReqUUIDv7  = "018f0000-0000-7000-8000-000000000001"
	validGrp1UUIDv7 = "018f0000-0000-7000-8000-000000000011"
	validGrp2UUIDv7 = "018f0000-0000-7000-8000-000000000012"
	validUUIDv4     = "550e8400-e29b-41d4-a716-446655440000"
	validTimeUUID   = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
)

func TestSyncPayload_Validate(t *testing.T) {
	t.Run("valid with dedup preserving first-seen", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: " " + validReqUUIDv7 + " ",
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: " " + validGrp1UUIDv7 + " ", LastMessageID: " " + validTimeUUID + " "},
				{GroupID: validGrp1UUIDv7, LastMessageID: ""},
				{GroupID: validGrp2UUIDv7, LastMessageID: ""},
			},
		}
		require.NoError(t, p.Validate(2))
		assert.Equal(t, validReqUUIDv7, p.RequestID)
		require.Len(t, p.Groups, 2)
		assert.Equal(t, validGrp1UUIDv7, p.Groups[0].GroupID)
		assert.Equal(t, validTimeUUID, p.Groups[0].LastMessageID)
		assert.Equal(t, validGrp2UUIDv7, p.Groups[1].GroupID)
		assert.Equal(t, "", p.Groups[1].LastMessageID)
	})

	t.Run("empty requestId rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: "",
			Groups:    []groupmessaging.SyncGroupCursorPayload{{GroupID: validGrp1UUIDv7}},
		}
		require.Error(t, p.Validate(5))
	})

	t.Run("non-UUIDv7 requestId rejected", func(t *testing.T) {
		for _, bad := range []string{"not-a-uuid", validUUIDv4} {
			p := groupmessaging.SyncPayload{
				RequestID: bad,
				Groups:    []groupmessaging.SyncGroupCursorPayload{{GroupID: validGrp1UUIDv7}},
			}
			require.Error(t, p.Validate(5), "requestId=%q", bad)
		}
	})

	t.Run("empty groups rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{RequestID: validReqUUIDv7}
		require.Error(t, p.Validate(5))
	})

	t.Run("exceeds maxGroups after dedup", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: validReqUUIDv7,
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: validGrp1UUIDv7},
				{GroupID: validGrp2UUIDv7},
			},
		}
		require.Error(t, p.Validate(1))
	})

	t.Run("invalid groupId rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: validReqUUIDv7,
			Groups:    []groupmessaging.SyncGroupCursorPayload{{GroupID: validUUIDv4}},
		}
		require.Error(t, p.Validate(5))
	})

	t.Run("invalid lastMessageId rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: validReqUUIDv7,
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: validGrp1UUIDv7, LastMessageID: "not-timeuuid"},
			},
		}
		require.Error(t, p.Validate(5))
	})
}

func TestToSyncBatchData_And_ToSyncDoneData(t *testing.T) {
	t.Run("nil slices serialize as [] not null", func(t *testing.T) {
		batch := groupmessaging.ToSyncBatchData(validReqUUIDv7, groupmessaging.SyncBatch{
			GroupID:    validGrp1UUIDv7,
			Items:      nil,
			NextCursor: validTimeUUID,
		})
		rawBatch, err := json.Marshal(batch)
		require.NoError(t, err)
		assert.Contains(t, string(rawBatch), `"items":[]`)
		assert.Contains(t, string(rawBatch), `"nextCursor":"`+validTimeUUID+`"`)

		done := groupmessaging.ToSyncDoneData(validReqUUIDv7, nil)
		rawDone, err := json.Marshal(done)
		require.NoError(t, err)
		assert.Contains(t, string(rawDone), `"groups":[]`)
	})

	t.Run("ciphertext base64 on body and empty string on delete", func(t *testing.T) {
		batch := groupmessaging.ToSyncBatchData(validReqUUIDv7, groupmessaging.SyncBatch{
			GroupID: validGrp1UUIDv7,
			Items: []groupmessaging.SyncMessageItem{
				{
					MessageID:      validTimeUUID,
					SentAtMs:       1700000000000,
					MessageType:    groupmessaging.MessageTypeBody,
					SenderUserID:   "u1",
					SenderDeviceID: "d1",
					Epoch:          3,
					Ciphertext:     []byte("secret-bytes"),
					Revision:       0,
				},
				{
					MessageID:       validTimeUUID,
					SentAtMs:        1700000001000,
					MessageType:     groupmessaging.MessageTypeDelete,
					SenderUserID:    "u1",
					SenderDeviceID:  "d1",
					Epoch:           3,
					Ciphertext:      nil,
					TargetMessageID: validTimeUUID,
					Revision:        1,
				},
			},
			NextCursor: "gms-opaque-cursor",
		})
		require.Len(t, batch.Items, 2)
		assert.Equal(t, "gms-opaque-cursor", batch.NextCursor)
		assert.Equal(t, base64.StdEncoding.EncodeToString([]byte("secret-bytes")), batch.Items[0].Ciphertext)
		assert.Equal(t, "", batch.Items[1].Ciphertext)
		assert.Equal(t, validTimeUUID, batch.Items[1].TargetMessageID)
		assert.Equal(t, int32(1), batch.Items[1].Revision)
	})

	t.Run("ToSyncDoneData preserves status, hasMore, nextCursor, resyncRequired verbatim", func(t *testing.T) {
		done := groupmessaging.ToSyncDoneData(validReqUUIDv7, []groupmessaging.SyncGroupStatus{
			{
				GroupID:        validGrp1UUIDv7,
				Status:         "OK",
				HasMore:        true,
				NextCursor:     validTimeUUID,
				ResyncRequired: false,
			},
			{
				GroupID:        validGrp2UUIDv7,
				Status:         "NOT_GROUP_DEVICE",
				HasMore:        false,
				NextCursor:     "",
				ResyncRequired: true,
			},
		})
		assert.Equal(t, validReqUUIDv7, done.RequestID)
		require.Len(t, done.Groups, 2)
		assert.Equal(t, groupmessaging.SyncDoneGroupItem{
			GroupID:        validGrp1UUIDv7,
			Status:         "OK",
			HasMore:        true,
			NextCursor:     validTimeUUID,
			ResyncRequired: false,
		}, done.Groups[0])
		assert.Equal(t, groupmessaging.SyncDoneGroupItem{
			GroupID:        validGrp2UUIDv7,
			Status:         "NOT_GROUP_DEVICE",
			HasMore:        false,
			NextCursor:     "",
			ResyncRequired: true,
		}, done.Groups[1])
	})
}
