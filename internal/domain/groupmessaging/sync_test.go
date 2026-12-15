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
	t.Run("valid with dedup preserving first-seen and historyVersion/epoch", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: " " + validReqUUIDv7 + " ",
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: " " + validGrp1UUIDv7 + " ", LastMessageID: " " + validTimeUUID + " ", HistoryVersion: 12, Epoch: 4},
				{GroupID: validGrp1UUIDv7, LastMessageID: "", HistoryVersion: 99, Epoch: 99},
				{GroupID: validGrp2UUIDv7, LastMessageID: "", HistoryVersion: 0, Epoch: 0},
			},
		}
		require.NoError(t, p.Validate(2))
		assert.Equal(t, validReqUUIDv7, p.RequestID)
		require.Len(t, p.Groups, 2)
		assert.Equal(t, validGrp1UUIDv7, p.Groups[0].GroupID)
		assert.Equal(t, validTimeUUID, p.Groups[0].LastMessageID)
		assert.Equal(t, int64(12), p.Groups[0].HistoryVersion)
		assert.Equal(t, int32(4), p.Groups[0].Epoch)
		assert.Equal(t, validGrp2UUIDv7, p.Groups[1].GroupID)
		assert.Equal(t, "", p.Groups[1].LastMessageID)
		assert.Equal(t, int64(0), p.Groups[1].HistoryVersion)
		assert.Equal(t, int32(0), p.Groups[1].Epoch)

		cursors := p.ToSyncCursors()
		require.Len(t, cursors, 2)
		assert.Equal(t, groupmessaging.SyncGroupCursor{
			GroupID:        validGrp1UUIDv7,
			LastMessageID:  validTimeUUID,
			HistoryVersion: 12,
			Epoch:          4,
		}, cursors[0])
		assert.Equal(t, groupmessaging.SyncGroupCursor{
			GroupID:        validGrp2UUIDv7,
			LastMessageID:  "",
			HistoryVersion: 0,
			Epoch:          0,
		}, cursors[1])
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

	t.Run("negative historyVersion rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: validReqUUIDv7,
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: validGrp1UUIDv7, HistoryVersion: -1, Epoch: 0},
			},
		}
		err := p.Validate(5)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "historyVersion")
	})

	t.Run("negative epoch rejected", func(t *testing.T) {
		p := groupmessaging.SyncPayload{
			RequestID: validReqUUIDv7,
			Groups: []groupmessaging.SyncGroupCursorPayload{
				{GroupID: validGrp1UUIDv7, HistoryVersion: 0, Epoch: -1},
			},
		}
		err := p.Validate(5)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "epoch")
	})
}

func TestToSyncStartedData_And_ToSyncSenderKeysData(t *testing.T) {
	t.Run("ToSyncStartedData maps all fields", func(t *testing.T) {
		got := groupmessaging.ToSyncStartedData(validReqUUIDv7, groupmessaging.SyncStarted{
			GroupID:        validGrp1UUIDv7,
			HistoryVersion: 42,
			ResyncRequired: true,
			StartCursor:    validTimeUUID,
		})
		assert.Equal(t, groupmessaging.SyncStartedData{
			RequestID:      validReqUUIDv7,
			GroupID:        validGrp1UUIDv7,
			HistoryVersion: 42,
			ResyncRequired: true,
			StartCursor:    validTimeUUID,
		}, got)
	})

	t.Run("ToSyncSenderKeysData serializes nil Keys as [] not null", func(t *testing.T) {
		got := groupmessaging.ToSyncSenderKeysData(validReqUUIDv7, groupmessaging.SyncSenderKeys{
			GroupID: validGrp1UUIDv7,
			Keys:    nil,
		})
		raw, err := json.Marshal(got)
		require.NoError(t, err)
		assert.Contains(t, string(raw), `"keys":[]`)
	})

	t.Run("ToSyncSenderKeysData maps sender keys with standard base64 SKDM", func(t *testing.T) {
		skdm := []byte("sender-key-distribution-bytes")
		got := groupmessaging.ToSyncSenderKeysData(validReqUUIDv7, groupmessaging.SyncSenderKeys{
			GroupID: validGrp1UUIDv7,
			Keys: []groupmessaging.SenderKeyRecord{
				{
					GroupID:        validGrp1UUIDv7,
					SenderDeviceID: "dev-2",
					Epoch:          5,
					SenderUserID:   "usr-2",
					SKDM:           skdm,
				},
			},
		})
		assert.Equal(t, validReqUUIDv7, got.RequestID)
		assert.Equal(t, validGrp1UUIDv7, got.GroupID)
		require.Len(t, got.Keys, 1)
		assert.Equal(t, groupmessaging.GetKeysAckItem{
			GroupID:        validGrp1UUIDv7,
			SenderDeviceID: "dev-2",
			Epoch:          5,
			SenderUserID:   "usr-2",
			SKDM:           base64.StdEncoding.EncodeToString(skdm),
		}, got.Keys[0])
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
				},
			},
			NextCursor: "gms-opaque-cursor",
		})
		require.Len(t, batch.Items, 2)
		assert.Equal(t, "gms-opaque-cursor", batch.NextCursor)
		assert.Equal(t, base64.StdEncoding.EncodeToString([]byte("secret-bytes")), batch.Items[0].Ciphertext)
		assert.Equal(t, json.RawMessage("null"), batch.Items[0].SystemPayload)
		assert.Equal(t, "", batch.Items[1].Ciphertext)
		assert.Equal(t, validTimeUUID, batch.Items[1].TargetMessageID)
	})

	t.Run("systemPayload nested JSON object on wire for status rows", func(t *testing.T) {
		const payload = `{"action":"group.member_added","groupId":"g1"}`
		batch := groupmessaging.ToSyncBatchData(validReqUUIDv7, groupmessaging.SyncBatch{
			GroupID: validGrp1UUIDv7,
			Items: []groupmessaging.SyncMessageItem{
				{
					MessageID:     validTimeUUID,
					SentAtMs:      1700000002000,
					MessageType:   groupmessaging.MessageTypeStatus,
					SystemPayload: payload,
				},
			},
		})
		require.Len(t, batch.Items, 1)
		assert.Equal(t, int32(4), batch.Items[0].MessageType)
		assert.Equal(t, "", batch.Items[0].Ciphertext)
		assert.Equal(t, "", batch.Items[0].SenderDeviceID)
		assert.JSONEq(t, payload, string(batch.Items[0].SystemPayload))
		raw, err := json.Marshal(batch.Items[0])
		require.NoError(t, err)
		assert.Contains(t, string(raw), `"systemPayload":{`)
		assert.NotContains(t, string(raw), `"systemPayload":"{`)
	})

	t.Run("ToSyncDoneData preserves status, hasMore, nextCursor, resyncRequired, historyVersion verbatim", func(t *testing.T) {
		done := groupmessaging.ToSyncDoneData(validReqUUIDv7, []groupmessaging.SyncGroupStatus{
			{
				GroupID:        validGrp1UUIDv7,
				Status:         "OK",
				HasMore:        true,
				NextCursor:     validTimeUUID,
				ResyncRequired: false,
				HistoryVersion: 17,
			},
			{
				GroupID:        validGrp2UUIDv7,
				Status:         "GROUP_NOT_FOUND",
				HasMore:        false,
				NextCursor:     "",
				ResyncRequired: true,
				HistoryVersion: 0,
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
			HistoryVersion: 17,
		}, done.Groups[0])
		assert.Equal(t, groupmessaging.SyncDoneGroupItem{
			GroupID:        validGrp2UUIDv7,
			Status:         "GROUP_NOT_FOUND",
			HasMore:        false,
			NextCursor:     "",
			ResyncRequired: true,
			HistoryVersion: 0,
		}, done.Groups[1])
	})
}
