package groupmessaging

import (
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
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

// SendPayload is the inbound JSON for group:send:message.
// Identity is never taken from the payload.
type SendPayload struct {
	GroupID         string             `json:"groupId"`
	ClientMessageID string             `json:"clientMessageId"`
	Epoch           int32              `json:"epoch"`
	ParticipantHash string             `json:"participantHash"` // hex
	Ciphertext      string             `json:"ciphertext"`      // base64
	Distributions   []SendDistribution `json:"distributions"`

	hash       []byte
	ciphertext []byte
	envelopes  []DeviceEnvelope
}

// SendDistribution is one optional SKDM row on group:send:message.
type SendDistribution struct {
	RecipientUserID   string `json:"recipientUserId"`
	RecipientDeviceID string `json:"recipientDeviceId"`
	SKDM              string `json:"skdm"` // base64
}

// SendAckData is the success data for group:send:message:ack.
type SendAckData struct {
	GroupID         string `json:"groupId"`
	MessageID       string `json:"messageId"`
	ClientMessageID string `json:"clientMessageId"`
	SentAtMs        int64  `json:"sentAtMs"`
	Epoch           int32  `json:"epoch"`
}

// SendFenceMismatchData is the success data for group:fence:mismatch.
type SendFenceMismatchData struct {
	GroupID         string   `json:"groupId"`
	ClientMessageID string   `json:"clientMessageId"`
	Epoch           int32    `json:"epoch"`
	ParticipantHash string   `json:"participantHash"`
	UserIDs         []string `json:"userIds"`
}

const (
	participantHashLen = 32
	maxClientMessageID = 128
	maxDistributions   = 64
)

// Validate trims string fields, checks bounds, and decodes hex/base64
// into hash / ciphertext / envelopes for the use case. On failure it
// returns a field error; never logs decoded secret bytes.
func (p *SendPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	p.ClientMessageID = strings.TrimSpace(p.ClientMessageID)
	p.ParticipantHash = strings.TrimSpace(p.ParticipantHash)
	p.Ciphertext = strings.TrimSpace(p.Ciphertext)

	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if n := len(p.ClientMessageID); n < 1 || n > maxClientMessageID {
		return fmt.Errorf("clientMessageId: length must be 1..%d (got %d)", maxClientMessageID, n)
	}
	if p.Epoch < 1 {
		return errors.New("epoch: must be >= 1")
	}

	hash, err := hex.DecodeString(p.ParticipantHash)
	if err != nil {
		return fmt.Errorf("participantHash: invalid hex: %w", err)
	}
	if len(hash) != participantHashLen {
		return fmt.Errorf("participantHash: must decode to %d bytes (got %d)", participantHashLen, len(hash))
	}

	ct, err := base64.StdEncoding.DecodeString(p.Ciphertext)
	if err != nil {
		return fmt.Errorf("ciphertext: invalid base64: %w", err)
	}
	if len(ct) == 0 {
		return errors.New("ciphertext: required and must be non-empty")
	}

	dists := p.Distributions
	if dists == nil {
		dists = []SendDistribution{}
	}
	if len(dists) > maxDistributions {
		return fmt.Errorf("distributions: count exceeds maximum of %d", maxDistributions)
	}

	envelopes := make([]DeviceEnvelope, 0, len(dists))
	for i, d := range dists {
		userID := strings.TrimSpace(d.RecipientUserID)
		deviceID := strings.TrimSpace(d.RecipientDeviceID)
		skdmB64 := strings.TrimSpace(d.SKDM)
		if err := validate.UUIDv7(fmt.Sprintf("distributions[%d].recipientUserId", i), userID); err != nil {
			return err
		}
		if err := validate.UUIDv7(fmt.Sprintf("distributions[%d].recipientDeviceId", i), deviceID); err != nil {
			return err
		}
		skdm, err := base64.StdEncoding.DecodeString(skdmB64)
		if err != nil {
			return fmt.Errorf("distributions[%d].skdm: invalid base64: %w", i, err)
		}
		if len(skdm) == 0 {
			return fmt.Errorf("distributions[%d].skdm: required and must be non-empty", i)
		}
		envelopes = append(envelopes, DeviceEnvelope{
			RecipientUserID:   userID,
			RecipientDeviceID: deviceID,
			SKDM:              skdm,
		})
	}

	p.hash = hash
	p.ciphertext = ct
	p.envelopes = envelopes
	return nil
}

// Hash returns the validated 32-byte participant hash.
func (p *SendPayload) Hash() []byte { return p.hash }

// CiphertextBytes returns the validated ciphertext bytes.
func (p *SendPayload) CiphertextBytes() []byte { return p.ciphertext }

// Envelopes returns the validated device envelopes (never nil).
func (p *SendPayload) Envelopes() []DeviceEnvelope {
	if p.envelopes == nil {
		return []DeviceEnvelope{}
	}
	return p.envelopes
}

// ToSendFenceMismatchData maps a RosterFence onto group:fence:mismatch.
func ToSendFenceMismatchData(groupID, clientMessageID string, fence RosterFence) SendFenceMismatchData {
	ack := ToGetFenceAckData(groupID, fence)
	return SendFenceMismatchData{
		GroupID:         ack.GroupID,
		ClientMessageID: clientMessageID,
		Epoch:           ack.Epoch,
		ParticipantHash: ack.ParticipantHash,
		UserIDs:         ack.UserIDs,
	}
}
