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
// ParticipantHash and DeviceHash are lowercase hex (no 0x);
// UserIDs is never null. DeviceHash is always present (empty string
// only if CurrentDeviceHash is nil/empty — not omitempty).
type GetFenceAckData struct {
	GroupID         string   `json:"groupId"`
	Epoch           int32    `json:"epoch"`
	ParticipantHash string   `json:"participantHash"`
	DeviceHash      string   `json:"deviceHash"`
	UserIDs         []string `json:"userIds"`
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

// GroupJoinAckData is the success data for group:chat:join:ack.
// Skeleton phase carries only groupId; later fields (onlineCount,
// presence, …) land here without renaming the ack event.
type GroupJoinAckData struct {
	GroupID string `json:"groupId"`
}

// ToGetFenceAckData maps a RosterFence onto the socket ack shape.
// ParticipantHash and DeviceHash are lowercase hex; nil UserIDs become [].
func ToGetFenceAckData(groupID string, fence RosterFence) GetFenceAckData {
	userIDs := fence.UserIDs
	if userIDs == nil {
		userIDs = []string{}
	}
	return GetFenceAckData{
		GroupID:         groupID,
		Epoch:           fence.CurrentEpoch,
		ParticipantHash: hex.EncodeToString(fence.CurrentParticipantHash),
		DeviceHash:      hex.EncodeToString(fence.CurrentDeviceHash),
		UserIDs:         userIDs,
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
// Devices is never null. DeviceHash is lowercase hex (no 0x); the
// JSON key is always present (not omitempty).
type GetDevicesAckData struct {
	GroupID    string              `json:"groupId"`
	Devices    []GetDevicesAckItem `json:"devices"`
	DeviceHash string              `json:"deviceHash"`
}

// GetDevicesAckItem is one registered device on the wire.
type GetDevicesAckItem struct {
	UserID   string `json:"userId"`
	DeviceID string `json:"deviceId"`
}

// ToGetDevicesAckData maps devices + hash onto the socket ack shape.
// Nil devices become []. DeviceHash is lowercase hex.
func ToGetDevicesAckData(groupID string, devices []GroupDevice, deviceHash []byte) GetDevicesAckData {
	items := make([]GetDevicesAckItem, 0, len(devices))
	for _, d := range devices {
		items = append(items, GetDevicesAckItem{
			UserID:   d.UserID,
			DeviceID: d.DeviceID,
		})
	}
	return GetDevicesAckData{
		GroupID:    groupID,
		Devices:    items,
		DeviceHash: hex.EncodeToString(deviceHash),
	}
}

// SendPayload is the inbound JSON for group:send:message.
// Identity is never taken from the payload.
// MessageType: omit/0/1 = body, 4 = status; 2/3 rejected (use delete/edit).
type SendPayload struct {
	GroupID         string             `json:"groupId"`
	ClientMessageID string             `json:"clientMessageId"`
	Epoch           int32              `json:"epoch"`
	ParticipantHash string             `json:"participantHash"` // hex
	Ciphertext      string             `json:"ciphertext"`      // base64
	MessageType     int32              `json:"messageType"`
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
// UserIDs is never null. Empty means GMS replayed an idempotent
// send — not that the group is gone. Revision is always 0 on a body.
type SendAckData struct {
	GroupID         string   `json:"groupId"`
	MessageID       string   `json:"messageId"`
	ClientMessageID string   `json:"clientMessageId"`
	SentAtMs        int64    `json:"sentAtMs"`
	Epoch           int32    `json:"epoch"`
	UserIDs         []string `json:"userIds"`
	Revision        int32    `json:"revision"`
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
		Revision:        ack.Revision,
	}
}

// ReceiveData is the success data for group:receive:message. Shape matches
// one group:messages:list item plus groupId. Ciphertext is standard
// base64. MessageType is 1 body, 2 delete, 3 edit, or 4 status.
// TargetMessageID is empty on body/status, set on delete/edit. Revision
// is 0 on body/status; target.revision+1 on edit/delete.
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
	Revision        int32  `json:"revision"`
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
		Revision:        ack.Revision,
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
		Revision:        ack.Revision,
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
		Revision:        item.Revision,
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
// DeviceHash follows the same hex rules as GetFenceAckData.
type SendFenceMismatchData struct {
	GroupID         string   `json:"groupId"`
	ClientMessageID string   `json:"clientMessageId"`
	Epoch           int32    `json:"epoch"`
	ParticipantHash string   `json:"participantHash"`
	DeviceHash      string   `json:"deviceHash"`
	UserIDs         []string `json:"userIds"`
}

const (
	participantHashLen = 32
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
	switch p.MessageType {
	case 0:
		p.MessageType = MessageTypeBody
	case MessageTypeBody, MessageTypeStatus:
	default:
		return fmt.Errorf("messageType: must be %d (body) or %d (status)", MessageTypeBody, MessageTypeStatus)
	}

	hash, err := decodeParticipantHash(p.ParticipantHash)
	if err != nil {
		return err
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

	p.hash = hash
	p.ciphertext = ct
	p.envelopes = envelopes
	return nil
}

// decodeParticipantHash hex-decodes a trimmed participantHash and
// requires exactly participantHashLen bytes.
func decodeParticipantHash(s string) ([]byte, error) {
	hash, err := hex.DecodeString(s)
	if err != nil {
		return nil, fmt.Errorf("participantHash: invalid hex: %w", err)
	}
	if len(hash) != participantHashLen {
		return nil, fmt.Errorf("participantHash: must decode to %d bytes (got %d)", participantHashLen, len(hash))
	}
	return hash, nil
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

// UnreadPayload is the inbound JSON for group:unread:get. Identity is
// never taken from the payload. The client supplies the groups it wants
// badges for — the gateway has no user→groups lookup, and GMS drops any
// group the session user is not an active member of.
type UnreadPayload struct {
	GroupIDs []string `json:"groupIds"` // UUIDv7s
}

// Validate trims and checks each id as UUIDv7, drops duplicates keeping
// first-seen order, and requires 1..maxGroups distinct ids. maxGroups
// comes from config group_messaging.max_unread_groups (must stay at or
// under GMS max_unread_groups). On success GroupIDs holds the trimmed,
// deduplicated list.
func (p *UnreadPayload) Validate(maxGroups int) error {
	if maxGroups <= 0 {
		return fmt.Errorf("groupIds: max groups is not configured")
	}
	if len(p.GroupIDs) == 0 {
		return fmt.Errorf("groupIds: length must be 1..%d (got 0)", maxGroups)
	}

	seen := make(map[string]struct{}, len(p.GroupIDs))
	unique := make([]string, 0, len(p.GroupIDs))
	for i, raw := range p.GroupIDs {
		id := strings.TrimSpace(raw)
		if err := validate.UUIDv7(fmt.Sprintf("groupIds[%d]", i), id); err != nil {
			return err
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if n := len(unique); n > maxGroups {
		return fmt.Errorf("groupIds: length must be 1..%d (got %d)", maxGroups, n)
	}
	p.GroupIDs = unique
	return nil
}

// UnreadAckItem is one group's badge on the wire.
type UnreadAckItem struct {
	GroupID           string `json:"groupId"`
	UnreadCount       int64  `json:"unreadCount"`
	Capped            bool   `json:"capped"`
	LastReadMessageID string `json:"lastReadMessageId"`
	LastMessageID     string `json:"lastMessageId"`
}

// UnreadAckData is the success data for group:unread:get:ack. A group
// the caller is not an active member of is absent, so Items can be
// shorter than the request — the client should treat a missing group as
// "no badge" and stop asking for it.
type UnreadAckData struct {
	Items []UnreadAckItem `json:"items"`
}

// ToUnreadAckData maps the GMS items onto the socket ack shape.
// Nil items become [].
func ToUnreadAckData(items []GroupUnreadItem) UnreadAckData {
	out := make([]UnreadAckItem, 0, len(items))
	for _, it := range items {
		out = append(out, UnreadAckItem{
			GroupID:           it.GroupID,
			UnreadCount:       it.UnreadCount,
			Capped:            it.Capped,
			LastReadMessageID: it.LastReadMessageID,
			LastMessageID:     it.LastMessageID,
		})
	}
	return UnreadAckData{Items: out}
}

// ListPayload is the inbound JSON for group:messages:list. Identity is
// never taken from the payload. beforeMessageId omitted/empty = first
// page. limit omitted/0 = GMS default.
type ListPayload struct {
	GroupID         string `json:"groupId"`
	BeforeMessageID string `json:"beforeMessageId"`
	Limit           int32  `json:"limit"`
}

// Validate trims groupId (UUIDv7) and beforeMessageId (empty or
// TIMEUUID). limit 0 is allowed; any other value must be 1..maxPage.
func (p *ListPayload) Validate(maxPage int) error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	p.BeforeMessageID = strings.TrimSpace(p.BeforeMessageID)
	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if p.BeforeMessageID != "" {
		if err := validate.TIMEUUID("beforeMessageId", p.BeforeMessageID); err != nil {
			return err
		}
	}
	if maxPage <= 0 {
		return fmt.Errorf("limit: max page is not configured")
	}
	if p.Limit != 0 && (p.Limit < 1 || p.Limit > int32(maxPage)) {
		return fmt.Errorf("limit: must be 1..%d (got %d)", maxPage, p.Limit)
	}
	return nil
}

// ListAckItem is one timeline row on the wire. Ciphertext is standard
// base64 (empty string on a delete). TargetMessageID is empty on a
// body/status. Revision is 0 on body/status; target.revision+1 on
// edit/delete. MessageType: 1 body, 2 delete, 3 edit, 4 status.
type ListAckItem struct {
	MessageID       string `json:"messageId"`
	SentAtMs        int64  `json:"sentAtMs"`
	MessageType     int32  `json:"messageType"`
	SenderUserID    string `json:"senderUserId"`
	SenderDeviceID  string `json:"senderDeviceId"`
	Epoch           int32  `json:"epoch"`
	Ciphertext      string `json:"ciphertext"`
	TargetMessageID string `json:"targetMessageId"`
	Revision        int32  `json:"revision"`
}

// ListAckData is the success data for group:messages:list:ack.
type ListAckData struct {
	GroupID string        `json:"groupId"`
	Items   []ListAckItem `json:"items"`
	HasMore bool          `json:"hasMore"`
}

// ToListAckData maps GMS items onto the socket ack. Nil items become [].
func ToListAckData(groupID string, items []ListItem, hasMore bool) ListAckData {
	out := make([]ListAckItem, 0, len(items))
	for _, it := range items {
		out = append(out, ListAckItem{
			MessageID:       it.MessageID,
			SentAtMs:        it.SentAtMs,
			MessageType:     it.MessageType,
			SenderUserID:    it.SenderUserID,
			SenderDeviceID:  it.SenderDeviceID,
			Epoch:           it.Epoch,
			Ciphertext:      base64.StdEncoding.EncodeToString(it.Ciphertext),
			TargetMessageID: it.TargetMessageID,
			Revision:        it.Revision,
		})
	}
	return ListAckData{GroupID: groupID, Items: out, HasMore: hasMore}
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
// edit — not that the group is gone. Revision is target.revision+1.
type EditAckData struct {
	GroupID         string   `json:"groupId"`
	MessageID       string   `json:"messageId"`
	ClientMessageID string   `json:"clientMessageId"`
	SentAtMs        int64    `json:"sentAtMs"`
	Epoch           int32    `json:"epoch"`
	TargetMessageID string   `json:"targetMessageId"`
	UserIDs         []string `json:"userIds"`
	Revision        int32    `json:"revision"`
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
		Revision:        ack.Revision,
	}
}

// ToSendFenceMismatchData maps a RosterFence onto group:fence:mismatch.
// Fence fields come from ToGetFenceAckData so ack and mismatch cannot drift.
func ToSendFenceMismatchData(groupID, clientMessageID string, fence RosterFence) SendFenceMismatchData {
	ack := ToGetFenceAckData(groupID, fence)
	return SendFenceMismatchData{
		GroupID:         ack.GroupID,
		ClientMessageID: clientMessageID,
		Epoch:           ack.Epoch,
		ParticipantHash: ack.ParticipantHash,
		DeviceHash:      ack.DeviceHash,
		UserIDs:         ack.UserIDs,
	}
}

// PutKeysPayload is the inbound JSON for group:keys:put.
// Identity is never taken from the payload. No ciphertext,
// clientMessageId, or deviceHash.
type PutKeysPayload struct {
	GroupID         string             `json:"groupId"`
	Epoch           int32              `json:"epoch"`
	ParticipantHash string             `json:"participantHash"` // hex
	Distributions   []SendDistribution `json:"distributions"`

	hash      []byte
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
	GroupID         string   `json:"groupId"`
	Epoch           int32    `json:"epoch"`
	ParticipantHash string   `json:"participantHash"`
	DeviceHash      string   `json:"deviceHash"`
	UserIDs         []string `json:"userIds"`
}

// Validate trims string fields, checks bounds, and decodes hex/base64
// into hash / envelopes for the use case. distributions is required
// (1..maxDistributions). Never logs decoded SKDM bytes.
func (p *PutKeysPayload) Validate() error {
	p.GroupID = strings.TrimSpace(p.GroupID)
	p.ParticipantHash = strings.TrimSpace(p.ParticipantHash)

	if err := validate.UUIDv7("groupId", p.GroupID); err != nil {
		return err
	}
	if p.Epoch < 1 {
		return errors.New("epoch: must be >= 1")
	}
	hash, err := decodeParticipantHash(p.ParticipantHash)
	if err != nil {
		return err
	}
	if n := len(p.Distributions); n < 1 || n > maxDistributions {
		return fmt.Errorf("distributions: length must be 1..%d (got %d)", maxDistributions, n)
	}
	envelopes, err := decodeDistributions(p.Distributions)
	if err != nil {
		return err
	}

	p.hash = hash
	p.envelopes = envelopes
	return nil
}

// Hash returns the validated 32-byte participant hash.
func (p *PutKeysPayload) Hash() []byte { return p.hash }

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
		GroupID:         ack.GroupID,
		Epoch:           ack.Epoch,
		ParticipantHash: ack.ParticipantHash,
		DeviceHash:      ack.DeviceHash,
		UserIDs:         ack.UserIDs,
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
