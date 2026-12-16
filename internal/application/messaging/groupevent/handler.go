// Package groupevent is the Kafka consumer for TopicGroupEvents
// (group.events). It decodes the canonical KafkaEnvelope, structured-
// logs, and for implemented actions delegates socket delivery to
// group.StateChangedFanOut (group:state:changed).
// group.member_added fans out group.you_were_added
// {groupId, addedBy, role, settings, version, systemMessageId} to each
// users[].userId and group.member_added
// {groupId, addedBy, users, version, systemMessageId} to remaining members;
// group.member_removed fans out
// group.you_were_removed to the removed userId and
// group.member_removed {groupId, userId, version} to remaining members;
// group.member_left fans out group.you_left to the leaving userId
// and group.member_left {groupId, userId, version} to remaining members;
// group.ownership_transferred fans out group.ownership_transferred
// to every active member (GetGroupMemberIDs);
// group.member_role_changed fans out group.member_role_changed
// to every active member (GetGroupMemberIDs);
// group.name_updated / group.description_updated fan out
// {groupId, systemMessageId} to every active member
// (GetGroupMemberIDs);
// group.settings_updated fans out {groupId, settings, systemMessageId}
// to every active member (GetGroupMemberIDs);
// group.deleted fans out group.deleted to memberIds.
// ActionGroupMessageReceiptStatus emits live
// group:message:delivered:sync / group:message:read:sync via
// RouteToUser to the sender (no DeviceEventStore).
// Unknown actions are accepted so a new group event never
// needs a gateway change to be observed.
//
// Roster lookup for remaining-member fan-out of member_added /
// member_removed / member_left is the only member listing this
// package does; socket emit still lives on StateChangedFanOut,
// same split as mediaevent → quality fan-out and
// signalkeysevents → LogoutFanOut / inline device.added emit.
//
// Onion: depends on the fan-out port, GroupInfoService, Dispatcher,
// and domain types. Sarama types never reach this package —
// kafka.ConsumerRunner strips them before calling Handle.
package groupevent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
)

const component = "group-events"

// Handler implements port.TopicHandler for group.events.
type Handler struct {
	fanOut   group.StateChangedFanOut
	members  groupinfo.GroupInfoService
	dispatch dispatcher.Dispatcher
}

// NewHandler wires the handler from the group state-changed fan-out,
// the cache-first group roster reader, and the live dispatcher.
func NewHandler(
	fanOut group.StateChangedFanOut,
	members groupinfo.GroupInfoService,
	dispatch dispatcher.Dispatcher,
) *Handler {
	return &Handler{fanOut: fanOut, members: members, dispatch: dispatch}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicGroupEvents }

// Handle decodes one KafkaEnvelope. Decode failures return an error
// so the runner records them; empty action is a warning and still
// returns nil (the message is otherwise well-formed JSON). Fan-out
// is best-effort and Handle still returns nil after a successful
// decode of an implemented action.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[json.RawMessage](value)
	if err != nil {
		logkit.Error(ctx, "failed to decode Kafka group event", err,
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode envelope: %w", err)
	}

	if env.Action == "" {
		slog.WarnContext(ctx, "Kafka group event has empty action",
			slog.String("envelope_id", env.ID),
			slog.Time("event.timestamp", env.Timestamp),
			slog.String("metadata.service", env.Metadata.Service),
			slog.String("event.data", string(env.Data)),
			logkit.Component(component),
		)
		return nil
	}

	slog.InfoContext(ctx, "Kafka group event received",
		slog.String("envelope_id", env.ID),
		slog.String("event.action", env.Action),
		slog.Bool("event.known_action", knownGroupAction(env.Action)),
		slog.Time("event.timestamp", env.Timestamp),
		slog.String("metadata.service", env.Metadata.Service),
		slog.String("event.data", string(env.Data)),
		logkit.Component(component),
	)

	switch env.Action {
	case messaging.TypeGroupCreated:
		return h.handleCreated(ctx, env)
	case messaging.TypeGroupMemberAdded:
		return h.handleMemberAdded(ctx, env)
	case messaging.TypeGroupMemberRemoved:
		return h.handleMemberRemoved(ctx, env)
	case messaging.TypeGroupMemberLeft:
		return h.handleMemberLeft(ctx, env)
	case messaging.TypeGroupOwnershipTransferred:
		return h.handleOwnershipTransferred(ctx, env)
	case messaging.TypeGroupMemberRoleChanged:
		return h.handleMemberRoleChanged(ctx, env)
	case messaging.TypeGroupNameUpdated:
		return h.handleNameUpdated(ctx, env)
	case messaging.TypeGroupDescriptionUpdated:
		return h.handleDescriptionUpdated(ctx, env)
	case messaging.TypeGroupSettingsUpdated:
		return h.handleSettingsUpdated(ctx, env)
	case messaging.TypeGroupDeleted:
		return h.handleDeleted(ctx, env)
	case messaging.ActionGroupMessageReceiptStatus:
		return h.handleReceiptStatus(ctx, env)
	default:
		return nil
	}
}

type receiptLivePayload struct {
	GroupID                string    `json:"groupId"`
	MessageID              string    `json:"messageId"`
	Status                 uint8     `json:"status"`
	ExpectedRecipientCount int       `json:"expectedRecipientCount"`
	Timestamp              time.Time `json:"timestamp"`
}

func (h *Handler) handleReceiptStatus(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.ReceiptStatusData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.message.receipt_status data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode receipt status data: %w", err)
	}

	if !messaging.IsKnownReceiptStatus(data.Status) {
		slog.WarnContext(ctx, "Kafka group receipt status unknown status, skipping",
			slog.String("envelope_id", env.ID),
			slog.Uint64("event.status", uint64(data.Status)),
			logkit.Component(component),
		)
		return nil
	}

	userID := strings.TrimSpace(data.SenderUserID)
	if userID == "" {
		return fmt.Errorf("group.events: missing senderUserId in receipt status payload")
	}

	wireEvent, ok := receiptWireEvent(data.Status)
	if !ok {
		return nil
	}

	msg := response.Success(wireEvent, receiptLivePayload{
		GroupID:                data.GroupID,
		MessageID:              data.MessageID,
		Status:                 data.Status,
		ExpectedRecipientCount: data.ExpectedRecipientCount,
		Timestamp:              env.Timestamp.UTC(),
	})
	if err := h.dispatch.RouteToUser(ctx, userID, msg); err != nil {
		slog.ErrorContext(ctx, "group receipt route to sender failed",
			slog.String("envelope_id", env.ID),
			slog.String("sender_user_id", userID),
			slog.String("group_id", data.GroupID),
			slog.String("message_id", data.MessageID),
			slog.String("event", wireEvent),
			slog.Any("err", err),
			logkit.Component(component),
		)
	}
	return nil
}

func receiptWireEvent(status uint8) (string, bool) {
	switch status {
	case messaging.ReceiptStatusDelivered:
		return event.GroupMessageDeliveredSync, true
	case messaging.ReceiptStatusRead:
		return event.GroupMessageReadSync, true
	default:
		return "", false
	}
}

func (h *Handler) handleCreated(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupCreatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.created data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.created data: %w", err)
	}

	h.fanOut.FanOut(ctx, data.MemberIDs, group.StateChangedPayload{
		Action: messaging.TypeGroupCreated,
		Data:   data,
	})
	return nil
}

func (h *Handler) handleDeleted(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	fmt.Println("handleDeleted 11111")
	var data messaging.GroupDeletedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.deleted data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.deleted data: %w", err)
	}
	fmt.Println("handleDeleted 22222")
	h.fanOut.FanOut(ctx, data.MemberIDs, group.StateChangedPayload{
		Action: messaging.TypeGroupDeleted,
		Data: group.DeletedData{
			DeletedBy:       data.DeletedBy,
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			Version:         data.Version,
		},
	})
	return nil
}

func (h *Handler) handleMemberAdded(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupMemberAddedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.member_added data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.member_added data: %w", err)
	}

	addedUserIDs := memberAddedUserIDs(data.Users)

	addedBy := toMemberAddedUser(data.AddedBy)

	h.fanOut.FanOut(ctx, addedUserIDs, group.StateChangedPayload{
		Action: group.YouWereAdded,
		Data: group.YouWereAddedData{
			AddedBy: addedBy,
			GroupID: data.GroupID,
			Role:    data.Role,
			Settings: group.SettingsData{
				AddOtherMembers:   data.Settings.AddOtherMembers,
				EditGroupSettings: data.Settings.EditGroupSettings,
				InviteViaLink:     data.Settings.InviteViaLink,
				JoinPolicy:        data.Settings.JoinPolicy,
				SendNewMessages:   data.Settings.SendNewMessages,
			},
			SystemMessageID: data.SystemMessageID,
			Version:         data.Version,
		},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, addedUserIDs, group.StateChangedPayload{
		Action: group.MemberAdded,
		Data: group.MemberAddedData{
			AddedBy:         addedBy,
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			Users:           toMemberAddedUsers(data.Users),
			Version:         data.Version,
		},
	})
	return nil
}

func (h *Handler) handleMemberRemoved(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupMemberRemovedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.member_removed data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.member_removed data: %w", err)
	}

	h.fanOut.FanOut(ctx, []string{data.UserID}, group.StateChangedPayload{
		Action: group.YouWereRemoved,
		Data: group.YouWereRemovedData{
			GroupID:         data.GroupID,
			RemovedBy:       data.RemovedBy,
			SystemMessageID: data.SystemMessageID,
			UserID:          data.UserID,
			Version:         data.Version,
		},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.UserID}, group.StateChangedPayload{
		Action: group.MemberRemoved,
		Data: group.MemberRemovedData{
			GroupID:         data.GroupID,
			RemovedBy:       data.RemovedBy,
			SystemMessageID: data.SystemMessageID,
			UserID:          data.UserID,
			Version:         data.Version,
		},
	})
	return nil
}

func (h *Handler) handleMemberLeft(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	fmt.Println("handleMemberLeft 11111")
	var data messaging.GroupMemberLeftData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.member_left data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.member_left data: %w", err)
	}
	fmt.Println("handleMemberLeft 22222")
	h.fanOut.FanOut(ctx, []string{data.UserID}, group.StateChangedPayload{
		Action: group.YouLeft,
		Data: group.YouLeftData{
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
		},
	})

	fmt.Println("handleMemberLeft 33333")
	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.UserID}, group.StateChangedPayload{
		Action: group.MemberLeft,
		Data: group.MemberLeftData{
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			UserID:          data.UserID,
			Version:         data.Version,
		},
	})
	return nil
}

func (h *Handler) handleOwnershipTransferred(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupOwnershipTransferredData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.ownership_transferred data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.ownership_transferred data: %w", err)
	}

	h.fanOutToActiveMembers(ctx, env.ID, data.GroupID, "ownership_transferred", group.StateChangedPayload{
		Action: group.OwnershipTransferred,
		Data: group.OwnershipTransferredData{
			GroupID:              data.GroupID,
			NewOwnerID:           data.NewOwnerID,
			NewOwnerPreviousRole: data.NewOwnerPreviousRole,
			PreviousOwnerID:      data.PreviousOwnerID,
			SystemMessageID:      data.SystemMessageID,
		},
	})
	return nil
}

func (h *Handler) handleMemberRoleChanged(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupMemberRoleChangedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.member_role_changed data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.member_role_changed data: %w", err)
	}

	h.fanOutToActiveMembers(ctx, env.ID, data.GroupID, "member_role_changed", group.StateChangedPayload{
		Action: group.MemberRoleChanged,
		Data: group.MemberRoleChangedData{
			FromRole:        data.FromRole,
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			ToRole:          data.ToRole,
			UserID:          data.UserID,
		},
	})
	return nil
}

func (h *Handler) handleNameUpdated(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupNameUpdatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.name_updated data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.name_updated data: %w", err)
	}

	h.fanOutToActiveMembers(ctx, env.ID, data.GroupID, "name_updated", group.StateChangedPayload{
		Action: group.NameUpdated,
		Data: group.NameUpdatedData{
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			UpdatedBy:       data.UpdatedBy,
		},
	})
	return nil
}

func (h *Handler) handleDescriptionUpdated(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupDescriptionUpdatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.description_updated data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.description_updated data: %w", err)
	}

	h.fanOutToActiveMembers(ctx, env.ID, data.GroupID, "description_updated", group.StateChangedPayload{
		Action: group.DescriptionUpdated,
		Data: group.DescriptionUpdatedData{
			GroupID:         data.GroupID,
			SystemMessageID: data.SystemMessageID,
			UpdatedBy:       data.UpdatedBy,
		},
	})
	return nil
}

func (h *Handler) handleSettingsUpdated(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupSettingsUpdatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.settings_updated data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.settings_updated data: %w", err)
	}

	h.fanOutToActiveMembers(ctx, env.ID, data.GroupID, "settings_updated", group.StateChangedPayload{
		Action: group.SettingsUpdated,
		Data: group.SettingsUpdatedData{
			GroupID: data.GroupID,
			Settings: group.SettingsData{
				AddOtherMembers:   data.Settings.AddOtherMembers,
				EditGroupSettings: data.Settings.EditGroupSettings,
				InviteViaLink:     data.Settings.InviteViaLink,
				JoinPolicy:        data.Settings.JoinPolicy,
				SendNewMessages:   data.Settings.SendNewMessages,
			},
			SystemMessageID: data.SystemMessageID,
		},
	})
	return nil
}

// fanOutToActiveMembers loads the active roster and pushes payload
// to every member. Roster lookup failures are logged and swallowed
// (same contract as ownership / role fan-out).
func (h *Handler) fanOutToActiveMembers(ctx context.Context, envelopeID, groupID, logLabel string, payload group.StateChangedPayload) {
	memberIDs, err := h.members.GetGroupMemberIDs(ctx, groupID, "")
	if err != nil {
		logkit.Error(ctx, "failed to load group members for "+logLabel+" fan-out", err,
			slog.String("envelope_id", envelopeID),
			slog.String("group_id", groupID),
			logkit.Component(component),
		)
		return
	}
	if len(memberIDs) == 0 {
		return
	}
	h.fanOut.FanOut(ctx, memberIDs, payload)
}

func (h *Handler) fanOutToRemainingMembers(ctx context.Context, envelopeID, groupID string, excludedUserIDs []string, payload group.StateChangedPayload) {
	memberIDs, err := h.members.GetGroupMemberIDs(ctx, groupID, "")
	if err != nil {
		logkit.Error(ctx, "failed to load group members for remaining-member fan-out", err,
			slog.String("envelope_id", envelopeID),
			slog.String("group_id", groupID),
			slog.String("event.action", payload.Action),
			logkit.Component(component),
		)
		return
	}
	remaining := exceptUsers(memberIDs, excludedUserIDs)
	if len(remaining) == 0 {
		return
	}
	h.fanOut.FanOut(ctx, remaining, payload)
}

func exceptUsers(ids, excluded []string) []string {
	skip := make(map[string]struct{}, len(excluded))
	for _, id := range excluded {
		if id == "" {
			continue
		}
		skip[id] = struct{}{}
	}
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, ok := skip[id]; ok {
			continue
		}
		out = append(out, id)
	}
	return out
}

func memberAddedUserIDs(users []messaging.GroupMemberAddedUser) []string {
	out := make([]string, 0, len(users))
	for _, u := range users {
		if u.UserID == "" {
			continue
		}
		out = append(out, u.UserID)
	}
	return out
}

func toMemberAddedUser(u messaging.GroupMemberAddedUser) group.MemberAddedUser {
	return group.MemberAddedUser{
		DisplayName: u.DisplayName,
		UserID:      u.UserID,
	}
}

func toMemberAddedUsers(users []messaging.GroupMemberAddedUser) []group.MemberAddedUser {
	out := make([]group.MemberAddedUser, 0, len(users))
	for _, u := range users {
		out = append(out, toMemberAddedUser(u))
	}
	return out
}

func knownGroupAction(action string) bool {
	switch action {
	case messaging.TypeGroupCreated,
		messaging.TypeGroupMemberAdded,
		messaging.TypeGroupMemberRemoved,
		messaging.TypeGroupMemberLeft,
		messaging.TypeGroupOwnershipTransferred,
		messaging.TypeGroupMemberRoleChanged,
		messaging.TypeGroupNameUpdated,
		messaging.TypeGroupDescriptionUpdated,
		messaging.TypeGroupSettingsUpdated,
		messaging.TypeGroupDeleted,
		messaging.ActionGroupMessageReceiptStatus:
		return true
	default:
		return false
	}
}

var _ port.TopicHandler = (*Handler)(nil)
