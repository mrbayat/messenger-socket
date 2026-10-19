package groupmessaging

import (
	"encoding/hex"
	"strings"

	"socket-gateway-service/internal/domain/validate"
)

// GetFencePayload is the inbound JSON for group:fence.
// Identity is never taken from the payload — only groupId.
type GetFencePayload struct {
	GroupID string `json:"groupId"`
}

// Validate trims groupId and checks UUIDv7. On success GroupID holds
// the trimmed value.
func (p *GetFencePayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	return validate.UUIDv7("groupId", p.GroupID)
}

// GetFenceAckData is the success data for group:fence:ack.
// ParticipantHash is lowercase hex (no 0x); UserIDs is never null.
type GetFenceAckData struct {
	GroupID         string   `json:"groupId"`
	Epoch           int32    `json:"epoch"`
	ParticipantHash string   `json:"participantHash"`
	UserIDs         []string `json:"userIds"`
}

// GroupRef is the data payload for group:notfound.
type GroupRef struct {
	GroupID string `json:"groupId"`
}

// ToGetFenceAckData maps a RosterFence onto the socket ack shape.
// ParticipantHash is lowercase hex; nil UserIDs become [].
func ToGetFenceAckData(groupID string, fence RosterFence) GetFenceAckData {
	userIDs := fence.UserIDs
	if userIDs == nil {
		userIDs = []string{}
	}
	return GetFenceAckData{
		GroupID:         groupID,
		Epoch:           fence.CurrentEpoch,
		ParticipantHash: hex.EncodeToString(fence.CurrentParticipantHash),
		UserIDs:         userIDs,
	}
}
