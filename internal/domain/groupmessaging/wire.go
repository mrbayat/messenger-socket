package groupmessaging

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"socket-gateway-service/internal/domain/group"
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
// UserIDs is never null.
type GetFenceAckData struct {
	GroupID                   string   `json:"groupId"`
	Epoch                     int32    `json:"epoch"`
	ParticipantMobileRevision string   `json:"participantMobileRevision"`
	ParticipantWebRevision    string   `json:"participantWebRevision"`
	UserIDs                   []string `json:"userIds"`
}

// GroupRef is the data payload for group:notfound.
type GroupRef struct {
	GroupID string `json:"groupId"`
}

// GroupChatJoinPayload is the inbound JSON for group:chat:join.
// Identity is never taken from the payload — only groupId.
type GroupChatJoinPayload struct {
	GroupID string `json:"groupId"`
}

// Validate trims groupId and checks UUIDv7. On success GroupID holds
// the trimmed value.
func (p *GroupChatJoinPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	return validate.UUIDv7("groupId", p.GroupID)
}

// GroupChatLeavePayload is the inbound JSON for group:chat:leave.
// Same shape as join — identity is never taken from the payload.
type GroupChatLeavePayload struct {
	GroupID string `json:"groupId"`
}

// Validate trims groupId and checks UUIDv7. On success GroupID holds
// the trimmed value.
func (p *GroupChatLeavePayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	return validate.UUIDv7("groupId", p.GroupID)
}

// ToGetFenceAckData maps a RosterFence onto the socket ack shape.
// Nil UserIDs become [].
func ToGetFenceAckData(groupID string, fence RosterFence) GetFenceAckData {
	userIDs := fence.UserIDs
	if userIDs == nil {
		userIDs = []string{}
	}
	return GetFenceAckData{
		GroupID:                   groupID,
		Epoch:                     fence.CurrentEpoch,
		ParticipantMobileRevision: fence.CurrentParticipantMobileRevision,
		ParticipantWebRevision:    fence.CurrentParticipantWebRevision,
		UserIDs:                   userIDs,
	}
}

// MembersOnlineData is the success data for group:members:online
// (join snapshot). OnlineCount is other members privacy-visible as
// ONLINE to the requester (requester excluded). Emitted only when
// OnlineCount > 0.
type MembersOnlineData struct {
	GroupID     string `json:"groupId"`
	OnlineCount int    `json:"onlineCount"`
}

// GroupPresenceUpdateData is the server-push data for
// group:presence:update when a member goes ONLINE (+1) or OFFLINE (−1)
// for viewers subscribed via group:chat:join. Status is the messaging
// presence enum string ("ONLINE" | "OFFLINE").
type GroupPresenceUpdateData struct {
	GroupID string `json:"groupId"`
	Status  string `json:"status"`
}

// GetDevicesAckData is the success data for group:devices:get:ack.
// Devices is never null.
type GetDevicesAckData struct {
	GroupID                string              `json:"groupId"`
	Devices                []GetDevicesAckItem `json:"devices"`
	ParticipantWebRevision string              `json:"participantWebRevision"`
}

// GetDevicesAckItem is one registered device on the wire.
type GetDevicesAckItem struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}

// ToGetDevicesAckData maps devices + participant web revision onto the socket ack shape.
// Nil devices become [].
func ToGetDevicesAckData(groupID string, devices []GroupDevice, participantWebRevision string) GetDevicesAckData {
	items := make([]GetDevicesAckItem, 0, len(devices))
	for _, d := range devices {
		items = append(items, GetDevicesAckItem{
			UserID:   d.UserID,
			DeviceID: d.DeviceID,
		})
	}
	return GetDevicesAckData{
		GroupID:                groupID,
		Devices:                items,
		ParticipantWebRevision: participantWebRevision,
	}
}

// SendPayload is the inbound JSON for group:send:message.
// Identity is never taken from the payload. Message type is not a
// client field — GMS persists send as body; edit/delete use their
// own events.
type SendPayload struct {
	GroupID                   string             `json:"groupId"`
	ClientMessageID           string             `json:"clientMessageId"`
	Epoch                     int32              `json:"epoch"`
	ParticipantMobileRevision string             `json:"participantMobileRevision"`
	ParticipantWebRevision    string             `json:"participantWebRevision"`
	Ciphertext                string             `json:"ciphertext"` // base64
	Distributions             []SendDistribution `json:"distributions"`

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
// UserIDs is never null. Empty means GMS replayed an idempotent
// send — not that the group is gone.
type SendAckData struct {
	GroupID         string   `json:"groupId"`
	MessageID       string   `json:"messageId"`
	ClientMessageID string   `json:"clientMessageId"`
	SentAtMs        int64    `json:"sentAtMs"`
	Epoch           int32    `json:"epoch"`
	UserIDs         []string `json:"userIds"`
}

// ToSendAckData maps a send result onto the socket ack.
// Nil UserIDs become [].
func ToSendAckData(groupID, clientMessageID string, ack SendResponse) SendAckData {
	userIDs := ack.UserIDs
	if userIDs == nil {
		userIDs = []string{}
	}
	return SendAckData{
		GroupID:         groupID,
		MessageID:       ack.MessageID,
		ClientMessageID: clientMessageID,
		SentAtMs:        ack.SentAtMs,
		Epoch:           ack.Epoch,
		UserIDs:         userIDs,
	}
}

// ReceiveData is the success data for group:receive:message. Ciphertext
// is standard base64. MessageType is 1 body, 2 delete, 3 edit, or 4
// status. TargetMessageID is empty on body/status, set on delete/edit.
type ReceiveData struct {
	GroupID         string `json:"groupId"`
	MessageID       string `json:"messageId"`
	SentAtMs        int64  `json:"sentAtMs"`
	MessageType     int32  `json:"messageType"`
	SenderUserID    string `json:"senderUserId"`
	SenderDeviceID  string `json:"senderDeviceId"`
	Epoch           int32  `json:"epoch"`
	Ciphertext      string `json:"ciphertext"`
	TargetMessageID string `json:"targetMessageId"`
}

// ToReceiveData builds a receive frame from the session sender, the
// inbound ciphertext, the resolved messageType (1 body / 4 status),
// and the GMS ack. Nil ciphertext → "". messageType 0 is treated as body.
func ToReceiveData(groupID, senderUserID, senderDeviceID string, ciphertext []byte, messageType int32, ack SendResponse) ReceiveData {
	if messageType == 0 {
		messageType = MessageTypeBody
	}
	return ReceiveData{
		GroupID:         groupID,
		MessageID:       ack.MessageID,
		SentAtMs:        ack.SentAtMs,
		MessageType:     messageType,
		SenderUserID:    senderUserID,
		SenderDeviceID:  senderDeviceID,
		Epoch:           ack.Epoch,
		Ciphertext:      base64.StdEncoding.EncodeToString(ciphertext),
		TargetMessageID: "",
	}
}

// ToReceiveEdit builds a group:receive:message frame for an EDIT
// row (messageType 3). TargetMessageID is the original body.
func ToReceiveEdit(groupID, senderUserID, senderDeviceID string, ciphertext []byte, ack EditResponse) ReceiveData {
	return ReceiveData{
		GroupID:         groupID,
		MessageID:       ack.MessageID,
		SentAtMs:        ack.SentAtMs,
		MessageType:     MessageTypeEdit,
		SenderUserID:    senderUserID,
		SenderDeviceID:  senderDeviceID,
		Epoch:           ack.Epoch,
		Ciphertext:      base64.StdEncoding.EncodeToString(ciphertext),
		TargetMessageID: ack.TargetMessageID,
	}
}

// ToReceiveDelete builds a group:receive:message frame for a
// DELETE row (messageType 2). Ciphertext is empty.
func ToReceiveDelete(groupID, senderUserID, senderDeviceID string, item DeleteItem) ReceiveData {
	return ReceiveData{
		GroupID:         groupID,
		MessageID:       item.MessageID,
		SentAtMs:        item.SentAtMs,
		MessageType:     MessageTypeDelete,
		SenderUserID:    senderUserID,
		SenderDeviceID:  senderDeviceID,
		Epoch:           item.Epoch,
		Ciphertext:      "",
		TargetMessageID: item.TargetMessageID,
	}
}

// FanoutTargets copies userIDs and drops blanks. Empty / all-blank
// → a nil slice (caller skips RouteToUsers). Order preserved.
func FanoutTargets(userIDs []string) []string {
	out := make([]string, 0, len(userIDs))
	for _, id := range userIDs {
		if id == "" {
			continue
		}
		out = append(out, id)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// SendFenceMismatchData is the success data for group:fence:mismatch.
type SendFenceMismatchData struct {
	GroupID                   string   `json:"groupId"`
	ClientMessageID           string   `json:"clientMessageId"`
	Epoch                     int32    `json:"epoch"`
	ParticipantMobileRevision string   `json:"participantMobileRevision"`
	ParticipantWebRevision    string   `json:"participantWebRevision"`
	UserIDs                   []string `json:"userIds"`
}

const (
	maxClientMessageID = 128
	maxDistributions   = 64
	minKeyQueries      = 1
	maxKeyQueries      = 64
)

// GetKeysPayload is the inbound JSON for group:keys:get.
// Identity is never taken from the payload — only queries.
type GetKeysPayload struct {
	Queries []GetKeysQuery `json:"queries"`
}

// GetKeysQuery is one point lookup in a keys batch.
type GetKeysQuery struct {
	GroupID        string `json:"groupId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Epoch          int32  `json:"epoch"`
}

// GetKeysAckData is the success data for group:keys:get:ack.
// Keys is never null.
type GetKeysAckData struct {
	Keys []GetKeysAckItem `json:"keys"`
}

// GetKeysAckItem is one SKDM hit on the wire (skdm = standard base64).
type GetKeysAckItem struct {
	GroupID        string `json:"groupId"`
	SenderDeviceID string `json:"senderDeviceId"`
	Epoch          int32  `json:"epoch"`
	SenderUserID   string `json:"senderUserId"`
	SKDM           string `json:"skdm"`
}

// Validate checks queries bounds and each query's UUIDv7 + epoch.
// Trimmed ids are written back onto the slice.
func (p *GetKeysPayload) Validate() error {
	if p.Queries == nil || len(p.Queries) < minKeyQueries || len(p.Queries) > maxKeyQueries {
		n := 0
		if p.Queries != nil {
			n = len(p.Queries)
		}
		return fmt.Errorf("queries: length must be %d..%d (got %d)", minKeyQueries, maxKeyQueries, n)
	}
	for i := range p.Queries {
		q := &p.Queries[i]
		q.GroupID = strings.TrimSpace(q.GroupID)
		q.SenderDeviceID = strings.TrimSpace(q.SenderDeviceID)
		if err := validate.UUIDv7(fmt.Sprintf("queries[%d].groupId", i), q.GroupID); err != nil {
			return err
		}
		if err := validate.UUIDv7(fmt.Sprintf("queries[%d].senderDeviceId", i), q.SenderDeviceID); err != nil {
			return err
		}
		if q.Epoch < 1 {
			return fmt.Errorf("queries[%d].epoch: must be >= 1", i)
		}
	}
	return nil
}

// ToSenderKeyQueries maps the validated payload to domain queries.
func (p *GetKeysPayload) ToSenderKeyQueries() []SenderKeyQuery {
	out := make([]SenderKeyQuery, 0, len(p.Queries))
	for _, q := range p.Queries {
		out = append(out, SenderKeyQuery{
			GroupID:        q.GroupID,
			SenderDeviceID: q.SenderDeviceID,
			Epoch:          q.Epoch,
		})
	}
	return out
}

// ToGetKeysAckData maps GMS hits onto the socket ack shape.
// records == nil → Keys: []. SKDM is standard base64.
func ToGetKeysAckData(records []SenderKeyRecord) GetKeysAckData {
	if records == nil {
		return GetKeysAckData{Keys: []GetKeysAckItem{}}
	}
	keys := make([]GetKeysAckItem, 0, len(records))
	for _, r := range records {
		keys = append(keys, GetKeysAckItem{
			GroupID:        r.GroupID,
			SenderDeviceID: r.SenderDeviceID,
			Epoch:          r.Epoch,
			SenderUserID:   r.SenderUserID,
			SKDM:           base64.StdEncoding.EncodeToString(r.SKDM),
		})
	}
	return GetKeysAckData{Keys: keys}
}

// Validate trims string fields, checks bounds, and decodes hex/base64
// into hash / ciphertext / envelopes for the use case. On failure it
// returns a field error; never logs decoded secret bytes.
func (p *SendPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	p.ClientMessageID = strings.TrimSpace(p.ClientMessageID)
	p.ParticipantMobileRevision = strings.TrimSpace(p.ParticipantMobileRevision)
	p.ParticipantWebRevision = strings.TrimSpace(p.ParticipantWebRevision)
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

	if p.ParticipantMobileRevision == "" && p.ParticipantWebRevision == "" {
		return errors.New("participantMobileRevision or participantWebRevision is required")
	}

	ct, err := base64.StdEncoding.DecodeString(p.Ciphertext)
	if err != nil {
		return fmt.Errorf("ciphertext: invalid base64: %w", err)
	}
	if len(ct) == 0 {
		return errors.New("ciphertext: required and must be non-empty")
	}

	if len(p.Distributions) > maxDistributions {
		return fmt.Errorf("distributions: count exceeds maximum of %d", maxDistributions)
	}
	envelopes, err := decodeDistributions(p.Distributions)
	if err != nil {
		return err
	}

	p.ciphertext = ct
	p.envelopes = envelopes
	return nil
}

// decodeDistributions validates each SKDM row (UUIDv7 recipient ids,
// non-empty standard-base64 skdm) and returns envelopes (never nil).
// Bounds on the slice length are the caller's job.
func decodeDistributions(dists []SendDistribution) ([]DeviceEnvelope, error) {
	envelopes := make([]DeviceEnvelope, 0, len(dists))
	for i, d := range dists {
		userID := strings.TrimSpace(d.RecipientUserID)
		deviceID := strings.TrimSpace(d.RecipientDeviceID)
		skdmB64 := strings.TrimSpace(d.SKDM)
		if err := validate.UUIDv7(fmt.Sprintf("distributions[%d].recipientUserId", i), userID); err != nil {
			return nil, err
		}
		if err := validate.UUIDv7(fmt.Sprintf("distributions[%d].recipientDeviceId", i), deviceID); err != nil {
			return nil, err
		}
		skdm, err := base64.StdEncoding.DecodeString(skdmB64)
		if err != nil {
			return nil, fmt.Errorf("distributions[%d].skdm: invalid base64: %w", i, err)
		}
		if len(skdm) == 0 {
			return nil, fmt.Errorf("distributions[%d].skdm: required and must be non-empty", i)
		}
		envelopes = append(envelopes, DeviceEnvelope{
			RecipientUserID:   userID,
			RecipientDeviceID: deviceID,
			SKDM:              skdm,
		})
	}
	return envelopes, nil
}

// CiphertextBytes returns the validated ciphertext bytes.
func (p *SendPayload) CiphertextBytes() []byte { return p.ciphertext }

// Envelopes returns the validated device envelopes (never nil).
func (p *SendPayload) Envelopes() []DeviceEnvelope {
	if p.envelopes == nil {
		return []DeviceEnvelope{}
	}
	return p.envelopes
}

// ClearAckData is the success data for group:clear:chat:ack.
// Routed to every live session of the session user (including the
// originator). DeviceID is the device that submitted the clear so
// other devices can apply the watermark; clients use it to recognize
// their own request.
type ClearAckData struct {
	GroupID       string `json:"groupId"`
	ClearedBefore string `json:"clearedBefore"`
	ClearedAtMs   int64  `json:"clearedAtMs"`
	DeviceID      string `json:"deviceId"`
}

// ToClearAckData maps a clear result onto the multi-device ack.
func ToClearAckData(groupID, deviceID, clearedBefore string, clearedAtMs int64) ClearAckData {
	return ClearAckData{
		GroupID:       groupID,
		ClearedBefore: clearedBefore,
		ClearedAtMs:   clearedAtMs,
		DeviceID:      deviceID,
	}
}

// EditPayload is the inbound JSON for group:edit:message: the send body
// (same keys and rules) plus the original message to edit. Identity is
// never taken from the payload.
type EditPayload struct {
	SendPayload
	TargetMessageID string `json:"targetMessageId"` // TIMEUUID of the original body
}

// Validate checks targetMessageId (TIMEUUID), then the embedded send
// fields (groupId, clientMessageId, epoch, participantHash, ciphertext,
// distributions).
func (p *EditPayload) Validate() error {
	p.TargetMessageID = strings.TrimSpace(p.TargetMessageID)
	if err := validate.TIMEUUID("targetMessageId", p.TargetMessageID); err != nil {
		return err
	}
	return p.SendPayload.Validate()
}

// EditAckData is the success data for group:edit:message:ack.
// UserIDs is never null. Empty means GMS replayed an idempotent
// edit — not that the group is gone.
type EditAckData struct {
	GroupID         string   `json:"groupId"`
	MessageID       string   `json:"messageId"`
	ClientMessageID string   `json:"clientMessageId"`
	SentAtMs        int64    `json:"sentAtMs"`
	Epoch           int32    `json:"epoch"`
	TargetMessageID string   `json:"targetMessageId"`
	UserIDs         []string `json:"userIds"`
}

// ToEditAckData maps an edit result onto the socket ack.
// Nil UserIDs become [].
func ToEditAckData(groupID, clientMessageID string, ack EditResponse) EditAckData {
	userIDs := ack.UserIDs
	if userIDs == nil {
		userIDs = []string{}
	}
	return EditAckData{
		GroupID:         groupID,
		MessageID:       ack.MessageID,
		ClientMessageID: clientMessageID,
		SentAtMs:        ack.SentAtMs,
		Epoch:           ack.Epoch,
		TargetMessageID: ack.TargetMessageID,
		UserIDs:         userIDs,
	}
}

// ToSendFenceMismatchData maps a RosterFence onto group:fence:mismatch.
// Fence fields come from ToGetFenceAckData so ack and mismatch cannot drift.
func ToSendFenceMismatchData(groupID, clientMessageID string, fence RosterFence) SendFenceMismatchData {
	ack := ToGetFenceAckData(groupID, fence)
	return SendFenceMismatchData{
		GroupID:                   ack.GroupID,
		ClientMessageID:           clientMessageID,
		Epoch:                     ack.Epoch,
		ParticipantMobileRevision: ack.ParticipantMobileRevision,
		ParticipantWebRevision:    ack.ParticipantWebRevision,
		UserIDs:                   ack.UserIDs,
	}
}

// PutKeysPayload is the inbound JSON for group:keys:put.
// Identity is never taken from the payload.
type PutKeysPayload struct {
	GroupID                   string             `json:"groupId"`
	Epoch                     int32              `json:"epoch"`
	ParticipantMobileRevision string             `json:"participantMobileRevision"`
	ParticipantWebRevision    string             `json:"participantWebRevision"`
	Distributions             []SendDistribution `json:"distributions"`

	envelopes []DeviceEnvelope
}

// PutKeysAckData is the success data for group:keys:put:ack.
// Epoch is the accepted fence; Written is the post-dedup row count.
type PutKeysAckData struct {
	GroupID string `json:"groupId"`
	Epoch   int32  `json:"epoch"`
	Written int32  `json:"written"`
}

// PutKeysFenceMismatchData is the group:fence:mismatch data for a
// rejected group:keys:put. Same fence fields as send's mismatch but
// without clientMessageId (put has none).
type PutKeysFenceMismatchData struct {
	GroupID                   string   `json:"groupId"`
	Epoch                     int32    `json:"epoch"`
	ParticipantMobileRevision string   `json:"participantMobileRevision"`
	ParticipantWebRevision    string   `json:"participantWebRevision"`
	UserIDs                   []string `json:"userIds"`
}

// Validate trims string fields, checks bounds, and decodes base64
// into envelopes for the use case. distributions is required
// (1..maxDistributions). Never logs decoded SKDM bytes.
func (p *PutKeysPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	p.ParticipantMobileRevision = strings.TrimSpace(p.ParticipantMobileRevision)
	p.ParticipantWebRevision = strings.TrimSpace(p.ParticipantWebRevision)

	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if p.Epoch < 1 {
		return errors.New("epoch: must be >= 1")
	}
	if p.ParticipantMobileRevision == "" && p.ParticipantWebRevision == "" {
		return errors.New("participantMobileRevision or participantWebRevision is required")
	}
	if n := len(p.Distributions); n < 1 || n > maxDistributions {
		return fmt.Errorf("distributions: length must be 1..%d (got %d)", maxDistributions, n)
	}
	envelopes, err := decodeDistributions(p.Distributions)
	if err != nil {
		return err
	}

	p.envelopes = envelopes
	return nil
}

// Envelopes returns the validated device envelopes (never nil).
func (p *PutKeysPayload) Envelopes() []DeviceEnvelope {
	if p.envelopes == nil {
		return []DeviceEnvelope{}
	}
	return p.envelopes
}

// maxDeleteTargets matches GMS messaging.max_delete_targets.
const maxDeleteTargets = 30

// maxHideTargets matches GMS HideGroupMessages batch size (1..15).
const maxHideTargets = 15

// maxAckTargets matches GMS messaging.max_ack_targets (Ack delivered /
// read batch size).
const maxAckTargets = 15

// validateAckMessageIDs trims groupId (UUIDv7) and every messageId
// (TIMEUUID), dedups first-seen, and requires 1..maxAckTargets unique
// ids. On success groupID and messageIDs hold the trimmed unique list.
func validateAckMessageIDs(groupID *string, messageIDs *[]string) error {
	*groupID = strings.TrimSpace(*groupID)
	if err := validate.UUIDv7("groupId", *groupID); err != nil {
		return err
	}
	if len(*messageIDs) == 0 {
		return fmt.Errorf("messageIds: length must be 1..%d (got 0)", maxAckTargets)
	}

	seen := make(map[string]struct{}, len(*messageIDs))
	unique := make([]string, 0, len(*messageIDs))
	for i, raw := range *messageIDs {
		id := strings.TrimSpace(raw)
		if err := validate.TIMEUUID(fmt.Sprintf("messageIds[%d]", i), id); err != nil {
			return err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if n := len(unique); n > maxAckTargets {
		return fmt.Errorf("messageIds: length must be 1..%d (got %d)", maxAckTargets, n)
	}
	*messageIDs = unique
	return nil
}

// DeletePayload is the inbound JSON for group:delete:message.
// Identity is never taken from the payload. No fence fields.
type DeletePayload struct {
	GroupID          string   `json:"groupId"`
	TargetMessageIDs []string `json:"targetMessageIds"` // TIMEUUIDs
}

// DeleteAckData is the success data for group:delete:message:ack.
// UserIDs is never null. Empty means GMS replayed every target.
type DeleteAckData struct {
	GroupID          string   `json:"groupId"`
	TargetMessageIDs []string `json:"targetMessageIds"`
	UserIDs          []string `json:"userIds"`
}

// ToDeleteAckData maps deleted ids and the GMS roster onto the ack.
// Nil slices become [].
func ToDeleteAckData(groupID string, targetIDs, userIDs []string) DeleteAckData {
	if targetIDs == nil {
		targetIDs = []string{}
	}
	if userIDs == nil {
		userIDs = []string{}
	}
	return DeleteAckData{
		GroupID:          groupID,
		TargetMessageIDs: targetIDs,
		UserIDs:          userIDs,
	}
}

// HidePayload is the inbound JSON for group:delete:message:me.
// Same shape as DeletePayload; batch capped at maxHideTargets (1..15).
type HidePayload struct {
	GroupID          string   `json:"groupId"`
	TargetMessageIDs []string `json:"targetMessageIds"` // TIMEUUIDs
}

// Validate trims and checks groupId (UUIDv7) and every targetMessageId
// (TIMEUUID), dedups first-seen, and requires 1..maxHideTargets unique
// ids. The unique list is written back onto TargetMessageIDs.
func (p *HidePayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if len(p.TargetMessageIDs) == 0 {
		return fmt.Errorf("targetMessageIds: length must be 1..%d (got 0)", maxHideTargets)
	}

	seen := make(map[string]struct{}, len(p.TargetMessageIDs))
	unique := make([]string, 0, len(p.TargetMessageIDs))
	for i, raw := range p.TargetMessageIDs {
		id := strings.TrimSpace(raw)
		if err := validate.TIMEUUID(fmt.Sprintf("targetMessageIds[%d]", i), id); err != nil {
			return err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if n := len(unique); n > maxHideTargets {
		return fmt.Errorf("targetMessageIds: length must be 1..%d (got %d)", maxHideTargets, n)
	}
	p.TargetMessageIDs = unique
	return nil
}

// HideAckData is the success data for group:delete:message:me:ack.
// Routed to every live session of the session user (including the
// originator). DeviceID is the device that submitted the hide so
// other devices can apply it; clients use it to recognize their own
// request. TargetMessageIDs is never null.
type HideAckData struct {
	GroupID          string   `json:"groupId"`
	TargetMessageIDs []string `json:"targetMessageIds"`
	DeviceID         string   `json:"deviceId"`
}

// ToHideAckData maps hidden ids onto the multi-device ack.
// Nil targetIDs become [].
func ToHideAckData(groupID, deviceID string, targetIDs []string) HideAckData {
	if targetIDs == nil {
		targetIDs = []string{}
	}
	return HideAckData{
		GroupID:          groupID,
		TargetMessageIDs: targetIDs,
		DeviceID:         deviceID,
	}
}

// GroupMessageRef is the data payload for group:message:notfound.
// TargetMessageIDs are the ids that were not deleted. Never null.
type GroupMessageRef struct {
	GroupID          string   `json:"groupId"`
	TargetMessageIDs []string `json:"targetMessageIds"`
}

// FailedDeleteTargets returns canonical ids whose GMS item Error is set.
// Nil/empty items → nil slice (caller supplies the request ids).
func FailedDeleteTargets(items []DeleteItem) []string {
	out := make([]string, 0)
	for _, it := range items {
		if it.Error != "" {
			out = append(out, it.TargetMessageID)
		}
	}
	return out
}

// Validate trims and checks groupId (UUIDv7) and every targetMessageId
// (TIMEUUID — the messageId from group:send:message:ack), then dedups
// keeping the first occurrence like GMS and requires 1..maxDeleteTargets
// unique ids. The unique list is written back onto TargetMessageIDs.
func (p *DeletePayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if len(p.TargetMessageIDs) == 0 {
		return fmt.Errorf("targetMessageIds: length must be 1..%d (got 0)", maxDeleteTargets)
	}

	seen := make(map[string]struct{}, len(p.TargetMessageIDs))
	unique := make([]string, 0, len(p.TargetMessageIDs))
	for i, raw := range p.TargetMessageIDs {
		id := strings.TrimSpace(raw)
		if err := validate.TIMEUUID(fmt.Sprintf("targetMessageIds[%d]", i), id); err != nil {
			return err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if n := len(unique); n > maxDeleteTargets {
		return fmt.Errorf("targetMessageIds: length must be 1..%d (got %d)", maxDeleteTargets, n)
	}
	p.TargetMessageIDs = unique
	return nil
}

// ToPutKeysFenceMismatchData maps a RosterFence onto group:fence:mismatch
// for group:keys:put. Fence fields come from ToGetFenceAckData.
func ToPutKeysFenceMismatchData(groupID string, fence RosterFence) PutKeysFenceMismatchData {
	ack := ToGetFenceAckData(groupID, fence)
	return PutKeysFenceMismatchData{
		GroupID:                   ack.GroupID,
		Epoch:                     ack.Epoch,
		ParticipantMobileRevision: ack.ParticipantMobileRevision,
		ParticipantWebRevision:    ack.ParticipantWebRevision,
		UserIDs:                   ack.UserIDs,
	}
}

// AckDeliveredPayload is the inbound JSON for group:message:delivered.
// Identity is never taken from the payload.
type AckDeliveredPayload struct {
	GroupID    string   `json:"groupId"`
	MessageIDs []string `json:"messageIds"`
}

// AckDeliveredAckItem is one per-id outcome on group:message:delivered:ack.
type AckDeliveredAckItem struct {
	MessageID              string `json:"messageId"`
	Applied                bool   `json:"applied"`
	DeliveredCount         int32  `json:"deliveredCount"`
	ExpectedRecipientCount int32  `json:"expectedRecipientCount"`
	Error                  string `json:"error"`
}

// AckDeliveredAckData is the success data for group:message:delivered:ack.
// Items is never null.
type AckDeliveredAckData struct {
	GroupID string                `json:"groupId"`
	Items   []AckDeliveredAckItem `json:"items"`
}

// ToAckDeliveredAckData maps the GMS batch onto the socket ack.
func ToAckDeliveredAckData(groupID string, items []AckDeliveredItem) AckDeliveredAckData {
	out := make([]AckDeliveredAckItem, 0, len(items))
	for _, it := range items {
		out = append(out, AckDeliveredAckItem{
			MessageID:              it.MessageID,
			Applied:                it.Applied,
			DeliveredCount:         it.DeliveredCount,
			ExpectedRecipientCount: it.ExpectedRecipientCount,
			Error:                  it.Error,
		})
	}
	return AckDeliveredAckData{GroupID: groupID, Items: out}
}

// Validate trims groupId (UUIDv7) and every messageId (TIMEUUID),
// dedups first-seen, and requires 1..maxAckTargets unique ids.
func (p *AckDeliveredPayload) Validate() error {
	return validateAckMessageIDs(&p.GroupID, &p.MessageIDs)
}

// AckReadPayload is the inbound JSON for group:message:read.
// Identity is never taken from the payload.
type AckReadPayload struct {
	GroupID    string   `json:"groupId"`
	MessageIDs []string `json:"messageIds"`
}

// AckReadAckItem is one per-id outcome on group:message:read:ack.
type AckReadAckItem struct {
	MessageID              string `json:"messageId"`
	Applied                bool   `json:"applied"`
	DeliveredCount         int32  `json:"deliveredCount"`
	ReadCount              int32  `json:"readCount"`
	ExpectedRecipientCount int32  `json:"expectedRecipientCount"`
	Error                  string `json:"error"`
}

// AckReadAckData is the success data for group:message:read:ack.
// Items is never null.
type AckReadAckData struct {
	GroupID string           `json:"groupId"`
	Items   []AckReadAckItem `json:"items"`
}

// ToAckReadAckData maps the GMS batch onto the socket ack.
func ToAckReadAckData(groupID string, items []AckReadItem) AckReadAckData {
	out := make([]AckReadAckItem, 0, len(items))
	for _, it := range items {
		out = append(out, AckReadAckItem{
			MessageID:              it.MessageID,
			Applied:                it.Applied,
			DeliveredCount:         it.DeliveredCount,
			ReadCount:              it.ReadCount,
			ExpectedRecipientCount: it.ExpectedRecipientCount,
			Error:                  it.Error,
		})
	}
	return AckReadAckData{GroupID: groupID, Items: out}
}

// Validate trims groupId (UUIDv7) and every messageId (TIMEUUID),
// dedups first-seen, and requires 1..maxAckTargets unique ids.
func (p *AckReadPayload) Validate() error {
	return validateAckMessageIDs(&p.GroupID, &p.MessageIDs)
}

// ReceiptsPayload is the inbound JSON for group:message:info.
// Identity is never taken from the payload.
type ReceiptsPayload struct {
	GroupID   string `json:"groupId"`
	MessageID string `json:"messageId"`
}

// ReceiptsAckItem is one recipient on group:message:info:ack.
// ReadAtMs 0 means delivered but not read.
type ReceiptsAckItem struct {
	UserID        string `json:"userId"`
	DeliveredAtMs int64  `json:"deliveredAtMs"`
	ReadAtMs      int64  `json:"readAtMs"`
}

// ReceiptsAckData is the success data for group:message:info:ack.
// Receipts is never null.
type ReceiptsAckData struct {
	GroupID   string            `json:"groupId"`
	MessageID string            `json:"messageId"`
	Receipts  []ReceiptsAckItem `json:"receipts"`
}

// ToReceiptsAckData maps the GMS response onto the socket ack.
func ToReceiptsAckData(groupID, messageID string, receipts []ReceiptEntry) ReceiptsAckData {
	out := make([]ReceiptsAckItem, 0, len(receipts))
	for _, r := range receipts {
		out = append(out, ReceiptsAckItem{
			UserID:        r.UserID,
			DeliveredAtMs: r.DeliveredAtMs,
			ReadAtMs:      r.ReadAtMs,
		})
	}
	return ReceiptsAckData{
		GroupID:   groupID,
		MessageID: messageID,
		Receipts:  out,
	}
}

// Validate trims groupId (UUIDv7) and messageId (TIMEUUID).
func (p *ReceiptsPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	p.MessageID = strings.TrimSpace(p.MessageID)
	return validate.TIMEUUID("messageId", p.MessageID)
}

// Error codes emitted on group:sync:error.
const (
	SyncErrTooManyConcurrentSyncs = "TOO_MANY_CONCURRENT_SYNCS"
	SyncErrTimeout                = "TIMEOUT"
	SyncErrBadRequest             = "BAD_REQUEST"
	SyncErrInternalError          = "INTERNAL_ERROR"
)

// MaxSyncReceiptGroups is the gateway-side cap aligned with GMS
// max_sync_receipt_groups (default 20).
const MaxSyncReceiptGroups = 20

// SyncSenderReceiptsGroupPayload is one group cursor on
// group:receipts:sync.
type SyncSenderReceiptsGroupPayload struct {
	GroupID        string `json:"groupId"`
	UpdatedAfterMs int64  `json:"updatedAfterMs"`
}

// SyncSenderReceiptsPayload is the inbound JSON for group:receipts:sync.
// Identity is never taken from the payload. Page size is server-side
// (GMS group.sync_receipt_page_size), not client-supplied.
type SyncSenderReceiptsPayload struct {
	Groups []SyncSenderReceiptsGroupPayload `json:"groups"`
}

// Validate trims and checks each groupId (UUIDv7), requires
// updatedAfterMs >= 0, deduplicates by groupId (first wins), and
// enforces 1..maxGroups.
func (p *SyncSenderReceiptsPayload) Validate(maxGroups int) error {
	if maxGroups <= 0 {
		return fmt.Errorf("groups: max groups is not configured")
	}
	if len(p.Groups) == 0 {
		return fmt.Errorf("groups: length must be 1..%d (got 0)", maxGroups)
	}

	seen := make(map[string]struct{}, len(p.Groups))
	unique := make([]SyncSenderReceiptsGroupPayload, 0, len(p.Groups))
	for i, g := range p.Groups {
		gid := strings.TrimSpace(g.GroupID)
		if err := validate.UUIDv7(fmt.Sprintf("groups[%d].groupId", i), gid); err != nil {
			return err
		}
		if g.UpdatedAfterMs < 0 {
			return fmt.Errorf("groups[%d].updatedAfterMs: must be >= 0", i)
		}
		if _, dup := seen[gid]; dup {
			continue
		}
		seen[gid] = struct{}{}
		unique = append(unique, SyncSenderReceiptsGroupPayload{
			GroupID:        gid,
			UpdatedAfterMs: g.UpdatedAfterMs,
		})
	}
	if len(unique) == 0 {
		return fmt.Errorf("groups: length must be 1..%d (got 0)", maxGroups)
	}
	if len(unique) > maxGroups {
		return fmt.Errorf("groups: length must be 1..%d (got %d)", maxGroups, len(unique))
	}
	p.Groups = unique
	return nil
}

// SyncSenderReceiptsItemData is one item on group:receipts:sync:ack.
type SyncSenderReceiptsItemData struct {
	GroupID                string `json:"groupId"`
	MessageID              string `json:"messageId"`
	Status                 uint32 `json:"status"`
	ExpectedRecipientCount int32  `json:"expectedRecipientCount"`
	UpdatedAtMs            int64  `json:"updatedAtMs"`
}

// SyncSenderReceiptsCursorData is one next-cursor on the ack.
type SyncSenderReceiptsCursorData struct {
	GroupID        string `json:"groupId"`
	UpdatedAfterMs int64  `json:"updatedAfterMs"`
}

// SyncSenderReceiptsAckData is the data block of group:receipts:sync:ack.
// Items and NextCursors are never null.
type SyncSenderReceiptsAckData struct {
	Items       []SyncSenderReceiptsItemData   `json:"items"`
	NextCursors []SyncSenderReceiptsCursorData `json:"nextCursors"`
	HasMore     bool                           `json:"hasMore"`
}

// ToSyncSenderReceiptsAckData maps a domain response onto the wire ack.
func ToSyncSenderReceiptsAckData(resp SyncSenderReceiptsResponse) SyncSenderReceiptsAckData {
	items := make([]SyncSenderReceiptsItemData, 0, len(resp.Items))
	for _, it := range resp.Items {
		items = append(items, SyncSenderReceiptsItemData{
			GroupID:                it.GroupID,
			MessageID:              it.MessageID,
			Status:                 it.Status,
			ExpectedRecipientCount: it.ExpectedRecipientCount,
			UpdatedAtMs:            it.UpdatedAtMs,
		})
	}
	cursors := make([]SyncSenderReceiptsCursorData, 0, len(resp.NextCursors))
	for _, c := range resp.NextCursors {
		cursors = append(cursors, SyncSenderReceiptsCursorData{
			GroupID:        c.GroupID,
			UpdatedAfterMs: c.UpdatedAfterMs,
		})
	}
	if items == nil {
		items = []SyncSenderReceiptsItemData{}
	}
	if cursors == nil {
		cursors = []SyncSenderReceiptsCursorData{}
	}
	return SyncSenderReceiptsAckData{Items: items, NextCursors: cursors, HasMore: resp.HasMore}
}

// SyncGroupCursorPayload is one group entry on the inbound group:sync payload.
type SyncGroupCursorPayload struct {
	GroupID        string `json:"groupId"`
	LastMessageID  string `json:"lastMessageId"`
	HistoryVersion int64  `json:"historyVersion"`
	Epoch          int32  `json:"epoch"`
}

// SyncPayload is the inbound JSON for group:sync.
// Identity is never taken from the payload.
type SyncPayload struct {
	RequestID string                   `json:"requestId"`
	Groups    []SyncGroupCursorPayload `json:"groups"`
}

// Validate trims and validates requestId (UUIDv7), checks each groupId
// (UUIDv7) and optional lastMessageId (TIMEUUID when non-empty), deduplicates
// groups by groupId keeping first-seen order, and enforces 1..maxGroups.
func (p *SyncPayload) Validate(maxGroups int) error {
	p.RequestID = strings.TrimSpace(p.RequestID)
	if err := validate.UUIDv7("requestId", p.RequestID); err != nil {
		return err
	}
	if maxGroups <= 0 {
		return fmt.Errorf("groups: max groups is not configured")
	}
	if len(p.Groups) == 0 {
		return fmt.Errorf("groups: length must be 1..%d (got 0)", maxGroups)
	}

	seen := make(map[string]struct{}, len(p.Groups))
	unique := make([]SyncGroupCursorPayload, 0, len(p.Groups))
	for i, g := range p.Groups {
		gid := strings.TrimSpace(g.GroupID)
		lastID := strings.TrimSpace(g.LastMessageID)
		if err := validate.UUIDv7(fmt.Sprintf("groups[%d].groupId", i), gid); err != nil {
			return err
		}
		if lastID != "" {
			if err := validate.TIMEUUID(fmt.Sprintf("groups[%d].lastMessageId", i), lastID); err != nil {
				return err
			}
		}
		if g.HistoryVersion < 0 {
			return fmt.Errorf("groups[%d].historyVersion: must be >= 0", i)
		}
		if g.Epoch < 0 {
			return fmt.Errorf("groups[%d].epoch: must be >= 0", i)
		}
		if _, dup := seen[gid]; dup {
			continue
		}
		seen[gid] = struct{}{}
		unique = append(unique, SyncGroupCursorPayload{
			GroupID:        gid,
			LastMessageID:  lastID,
			HistoryVersion: g.HistoryVersion,
			Epoch:          g.Epoch,
		})
	}
	if n := len(unique); n > maxGroups {
		return fmt.Errorf("groups: length must be 1..%d (got %d)", maxGroups, n)
	}
	p.Groups = unique
	return nil
}

// ToSyncCursors maps the validated payload groups onto domain cursors.
func (p *SyncPayload) ToSyncCursors() []SyncGroupCursor {
	out := make([]SyncGroupCursor, 0, len(p.Groups))
	for _, g := range p.Groups {
		out = append(out, SyncGroupCursor{
			GroupID:        g.GroupID,
			LastMessageID:  g.LastMessageID,
			HistoryVersion: g.HistoryVersion,
			Epoch:          g.Epoch,
		})
	}
	return out
}

// SyncBatchItem is one timeline record on group:sync:batch. Ciphertext
// is standard base64 (empty string when raw ciphertext is empty).
// SystemPayload is a nested JSON value for messageType 4 (parsed from
// GMS string); null when empty or not a system row.
type SyncBatchItem struct {
	MessageID       string          `json:"messageId"`
	SentAtMs        int64           `json:"sentAtMs"`
	MessageType     int32           `json:"messageType"`
	SenderUserID    string          `json:"senderUserId"`
	SenderDeviceID  string          `json:"senderDeviceId"`
	Epoch           int32           `json:"epoch"`
	Ciphertext      string          `json:"ciphertext"`
	TargetMessageID string          `json:"targetMessageId"`
	SystemPayload   json.RawMessage `json:"systemPayload"`
}

// SyncBatchData is the outbound data payload for group:sync:batch.
// Items is never null. NextCursor is forwarded verbatim from GMS.
type SyncBatchData struct {
	RequestID  string          `json:"requestId"`
	GroupID    string          `json:"groupId"`
	Items      []SyncBatchItem `json:"items"`
	NextCursor string          `json:"nextCursor"`
}

// ToSyncBatchData maps a domain SyncBatch onto the socket wire shape.
// Nil items become []. NextCursor is forwarded verbatim. SystemPayload
// strings from GMS are decoded into nested JSON on the wire.
func ToSyncBatchData(requestID string, batch SyncBatch) SyncBatchData {
	items := make([]SyncBatchItem, 0, len(batch.Items))
	for _, it := range batch.Items {
		items = append(items, SyncBatchItem{
			MessageID:       it.MessageID,
			SentAtMs:        it.SentAtMs,
			MessageType:     it.MessageType,
			SenderUserID:    it.SenderUserID,
			SenderDeviceID:  it.SenderDeviceID,
			Epoch:           it.Epoch,
			Ciphertext:      base64.StdEncoding.EncodeToString(it.Ciphertext),
			TargetMessageID: it.TargetMessageID,
			SystemPayload:   toSystemPayloadWire(it.SystemPayload),
		})
	}
	return SyncBatchData{
		RequestID:  requestID,
		GroupID:    batch.GroupID,
		Items:      items,
		NextCursor: batch.NextCursor,
	}
}

func toSystemPayloadWire(raw string) json.RawMessage {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return json.RawMessage("null")
	}
	if json.Valid([]byte(raw)) {
		return json.RawMessage(raw)
	}
	encoded, err := json.Marshal(raw)
	if err != nil {
		return json.RawMessage("null")
	}
	return encoded
}

// SyncStartedData is the outbound data payload for group:sync:started.
type SyncStartedData struct {
	RequestID      string `json:"requestId"`
	GroupID        string `json:"groupId"`
	HistoryVersion int64  `json:"historyVersion"`
	ResyncRequired bool   `json:"resyncRequired"`
	StartCursor    string `json:"startCursor"`
}

// ToSyncStartedData maps a domain SyncStarted onto the socket wire shape.
func ToSyncStartedData(requestID string, started SyncStarted) SyncStartedData {
	return SyncStartedData{
		RequestID:      requestID,
		GroupID:        started.GroupID,
		HistoryVersion: started.HistoryVersion,
		ResyncRequired: started.ResyncRequired,
		StartCursor:    started.StartCursor,
	}
}

// SyncSenderKeysData is the outbound data payload for group:sync:sender-keys.
// Keys is never null.
type SyncSenderKeysData struct {
	RequestID string           `json:"requestId"`
	GroupID   string           `json:"groupId"`
	Keys      []GetKeysAckItem `json:"keys"`
}

// ToSyncSenderKeysData maps streamed sender keys onto the socket wire shape.
// Nil keys become [].
func ToSyncSenderKeysData(requestID string, keys SyncSenderKeys) SyncSenderKeysData {
	ack := ToGetKeysAckData(keys.Keys)
	return SyncSenderKeysData{
		RequestID: requestID,
		GroupID:   keys.GroupID,
		Keys:      ack.Keys,
	}
}

// SyncDoneGroupItem is one group's terminal status on group:sync:done.
type SyncDoneGroupItem struct {
	GroupID        string `json:"groupId"`
	Status         string `json:"status"`
	HasMore        bool   `json:"hasMore"`
	NextCursor     string `json:"nextCursor"`
	ResyncRequired bool   `json:"resyncRequired"`
	HistoryVersion int64  `json:"historyVersion"`
}

// SyncDoneData is the outbound data payload for group:sync:done.
// Groups is never null.
type SyncDoneData struct {
	RequestID string              `json:"requestId"`
	Groups    []SyncDoneGroupItem `json:"groups"`
}

// ToSyncDoneData maps terminal group statuses onto group:sync:done.
// Nil statuses become [].
func ToSyncDoneData(requestID string, statuses []SyncGroupStatus) SyncDoneData {
	groups := make([]SyncDoneGroupItem, 0, len(statuses))
	for _, st := range statuses {
		groups = append(groups, SyncDoneGroupItem{
			GroupID:        st.GroupID,
			Status:         st.Status,
			HasMore:        st.HasMore,
			NextCursor:     st.NextCursor,
			ResyncRequired: st.ResyncRequired,
			HistoryVersion: st.HistoryVersion,
		})
	}
	return SyncDoneData{
		RequestID: requestID,
		Groups:    groups,
	}
}

// SyncErrorData is the outbound data payload for group:sync:error.
type SyncErrorData struct {
	RequestID string `json:"requestId"`
	Code      string `json:"code"`
}

// UserGroupAckEntry is one group row on group:list:ack.
// JoinedAt is RFC3339Nano UTC, or empty when the upstream value is unset.
type UserGroupAckEntry struct {
	GroupID   string `json:"groupId"`
	IsActive  bool   `json:"isActive"`
	CreatedBy string `json:"createdBy"`
	JoinedAt  string `json:"joinedAt"`
}

// UserGroupsAckData is the outbound data payload for group:list:ack.
// Version is the server user-groups version (TimeUUID or "-").
// Synced is true when this frame carries a fresh list. Groups is nil
// when the client's version already matched (Synced false); otherwise
// it is a non-nil slice (possibly empty) including inactive rows.
type UserGroupsAckData struct {
	Version string              `json:"version"`
	Synced  bool                `json:"synced"`
	Groups  []UserGroupAckEntry `json:"groups"`
}

// ToUserGroupsAckData maps domain user groups onto the socket ack shape.
// Nil groups become []. version is the server GetUserGroupsVersion value.
func ToUserGroupsAckData(version string, groups []group.UserGroup) UserGroupsAckData {
	if groups == nil {
		return UserGroupsAckData{Version: version, Synced: true, Groups: []UserGroupAckEntry{}}
	}
	out := make([]UserGroupAckEntry, 0, len(groups))
	for _, g := range groups {
		if g.GroupID == "" {
			continue
		}
		out = append(out, UserGroupAckEntry{
			GroupID:   g.GroupID,
			IsActive:  g.IsActive,
			CreatedBy: g.CreatedBy,
			JoinedAt:  g.JoinedAt,
		})
	}
	return UserGroupsAckData{Version: version, Synced: true, Groups: out}
}

// ToUserGroupsAckDataUnchanged is the ack when the client's version
// already matches the server — Synced is false and Groups is nil so
// the client keeps its cache.
func ToUserGroupsAckDataUnchanged(version string) UserGroupsAckData {
	return UserGroupsAckData{Version: version, Synced: false, Groups: nil}
}
