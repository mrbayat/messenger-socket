package groupmessaging_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"socket-gateway-service/internal/domain/groupmessaging"
)

const (
	receiptGrp1 = "018f0000-0000-7000-8000-000000000011"
	receiptGrp2 = "018f0000-0000-7000-8000-000000000012"
)

func TestSyncSenderReceiptsPayload_Validate(t *testing.T) {
	t.Run("accepts zero cursor and trims", func(t *testing.T) {
		p := groupmessaging.SyncSenderReceiptsPayload{
			Groups: []groupmessaging.SyncSenderReceiptsGroupPayload{
				{GroupID: " " + receiptGrp1 + " ", UpdatedAfterMs: 0},
				{GroupID: receiptGrp1, UpdatedAfterMs: 9},
			},
		}
		require.NoError(t, p.Validate(20))
		require.Len(t, p.Groups, 1)
		assert.Equal(t, receiptGrp1, p.Groups[0].GroupID)
		assert.Equal(t, int64(0), p.Groups[0].UpdatedAfterMs)
	})

	t.Run("rejects empty groups", func(t *testing.T) {
		p := groupmessaging.SyncSenderReceiptsPayload{}
		require.Error(t, p.Validate(20))
	})

	t.Run("rejects negative updatedAfterMs", func(t *testing.T) {
		p := groupmessaging.SyncSenderReceiptsPayload{
			Groups: []groupmessaging.SyncSenderReceiptsGroupPayload{
				{GroupID: receiptGrp1, UpdatedAfterMs: -1},
			},
		}
		require.Error(t, p.Validate(20))
	})

	t.Run("rejects over max groups", func(t *testing.T) {
		p := groupmessaging.SyncSenderReceiptsPayload{
			Groups: []groupmessaging.SyncSenderReceiptsGroupPayload{
				{GroupID: receiptGrp1},
				{GroupID: receiptGrp2},
			},
		}
		require.Error(t, p.Validate(1))
	})
}

func TestToSyncSenderReceiptsAckData_NeverNull(t *testing.T) {
	got := groupmessaging.ToSyncSenderReceiptsAckData(groupmessaging.SyncSenderReceiptsResponse{})
	assert.NotNil(t, got.Items)
	assert.NotNil(t, got.NextCursors)
	assert.False(t, got.HasMore)
}
