// Package groupevent is the Kafka consumer for TopicGroupEvents
// (group.events). It decodes the canonical KafkaEnvelope, structured-
// logs, and for implemented actions delegates socket delivery to
// group.StateChangedFanOut (group:state:changed). group.updated and
// group.settings_updated look up the live roster via
// GroupInfoService.GetGroupMemberIDs and fan out to those members.
// group.member_added fans out group.you_were_added to
// the added userIds and group.member_added {groupId, userIds, version}
// to remaining members; group.member_removed fans out
// group.you_were_removed to the removed userId and
// group.member_removed {groupId, userId, version} to remaining members;
// group.member_left fans out group.you_left to the leaving userId
// and group.member_left {groupId, userId, version} to remaining members;
// group.member_role_changed fans out group.your_role_changed to
// the affected userId and group.member_role_changed
// {groupId, userId, fromRole, toRole, version} to remaining members;
// group.ownership_transferred fans out group.you_became_owner to
// the new owner and group.ownership_transferred
// {groupId, newOwnerId, previousOwnerId, version} to remaining
// members; group.deleted fans out group.deleted to memberIds.
// Unknown actions are accepted so a new group event never
// needs a gateway change to be observed.
//
// Roster lookup for group.updated / group.settings_updated /
// remaining-member fan-out of member_added / member_removed /
// member_left / member_role_changed / ownership_transferred is the
// only member listing this package does; socket emit still lives on
// StateChangedFanOut, same split as mediaevent → quality fan-out
// and signalkeysevents → LogoutFanOut / inline device.added emit.
//
// Onion: depends on the fan-out port, GroupInfoService, and domain
// types. Sarama types never reach this package —
// kafka.ConsumerRunner strips them before calling Handle.
package groupevent

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
)

const component = "group-events"

// Handler implements port.TopicHandler for group.events.
type Handler struct {
	fanOut  group.StateChangedFanOut
	members groupinfo.GroupInfoService
}

// NewHandler wires the handler from the group state-changed fan-out
// and the cache-first group roster reader.
func NewHandler(fanOut group.StateChangedFanOut, members groupinfo.GroupInfoService) *Handler {
	return &Handler{fanOut: fanOut, members: members}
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
	case messaging.TypeGroupUpdated:
		return h.handleUpdated(ctx, env)
	case messaging.TypeGroupSettingsUpdated:
		return h.handleSettingsUpdated(ctx, env)
	case messaging.TypeGroupMemberAdded:
		return h.handleMemberAdded(ctx, env)
	case messaging.TypeGroupMemberRemoved:
		return h.handleMemberRemoved(ctx, env)
	case messaging.TypeGroupMemberLeft:
		return h.handleMemberLeft(ctx, env)
	case messaging.TypeGroupMemberRoleChanged:
		return h.handleMemberRoleChanged(ctx, env)
	case messaging.TypeGroupOwnershipTransferred:
		return h.handleOwnershipTransferred(ctx, env)
	case messaging.TypeGroupDeleted:
		return h.handleDeleted(ctx, env)
	default:
		return nil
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
	var data messaging.GroupDeletedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.deleted data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.deleted data: %w", err)
	}

	h.fanOut.FanOut(ctx, data.MemberIDs, group.StateChangedPayload{
		Action: messaging.TypeGroupDeleted,
		Data: group.DeletedData{
			DeletedBy: data.DeletedBy,
			GroupID:   data.GroupID,
			Version:   data.Version,
		},
	})
	return nil
}

func (h *Handler) handleUpdated(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupUpdatedData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.updated data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.updated data: %w", err)
	}

	memberIDs, err := h.members.GetGroupMemberIDs(ctx, data.GroupID, "")
	if err != nil {
		logkit.Error(ctx, "failed to load group members for group.updated", err,
			slog.String("envelope_id", env.ID),
			slog.String("group_id", data.GroupID),
			logkit.Component(component),
		)
		return nil
	}

	h.fanOut.FanOut(ctx, memberIDs, group.StateChangedPayload{
		Action: messaging.TypeGroupUpdated,
		Data:   data,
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

	memberIDs, err := h.members.GetGroupMemberIDs(ctx, data.GroupID, "")
	if err != nil {
		logkit.Error(ctx, "failed to load group members for group.settings_updated", err,
			slog.String("envelope_id", env.ID),
			slog.String("group_id", data.GroupID),
			logkit.Component(component),
		)
		return nil
	}

	h.fanOut.FanOut(ctx, memberIDs, group.StateChangedPayload{
		Action: messaging.TypeGroupSettingsUpdated,
		Data:   data,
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

	h.fanOut.FanOut(ctx, data.UserIDs, group.StateChangedPayload{
		Action: group.YouWereAdded,
		Data: group.YouWereAddedData{
			GroupID: data.GroupID,
			Version: data.Version,
		},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, data.UserIDs, group.StateChangedPayload{
		Action: group.MemberAdded,
		Data: group.MemberAddedData{
			GroupID: data.GroupID,
			UserIDs: data.UserIDs,
			Version: data.Version,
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
		Data:   group.YouWereRemovedData{GroupID: data.GroupID},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.UserID}, group.StateChangedPayload{
		Action: group.MemberRemoved,
		Data: group.MemberRemovedData{
			GroupID: data.GroupID,
			UserID:  data.UserID,
			Version: data.Version,
		},
	})
	return nil
}

func (h *Handler) handleMemberLeft(ctx context.Context, env messaging.KafkaEnvelope[json.RawMessage]) error {
	var data messaging.GroupMemberLeftData
	if err := json.Unmarshal(env.Data, &data); err != nil {
		logkit.Error(ctx, "failed to decode group.member_left data", err,
			slog.String("envelope_id", env.ID),
			logkit.Component(component),
		)
		return fmt.Errorf("group.events: decode group.member_left data: %w", err)
	}

	h.fanOut.FanOut(ctx, []string{data.UserID}, group.StateChangedPayload{
		Action: group.YouLeft,
		Data:   group.YouLeftData{GroupID: data.GroupID},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.UserID}, group.StateChangedPayload{
		Action: group.MemberLeft,
		Data: group.MemberLeftData{
			GroupID: data.GroupID,
			UserID:  data.UserID,
			Version: data.Version,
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

	h.fanOut.FanOut(ctx, []string{data.UserID}, group.StateChangedPayload{
		Action: group.YourRoleChanged,
		Data: group.YourRoleChangedData{
			GroupID:  data.GroupID,
			FromRole: data.FromRole,
			ToRole:   data.ToRole,
			Version:  data.Version,
		},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.UserID}, group.StateChangedPayload{
		Action: group.MemberRoleChanged,
		Data: group.MemberRoleChangedData{
			GroupID:  data.GroupID,
			UserID:   data.UserID,
			FromRole: data.FromRole,
			ToRole:   data.ToRole,
			Version:  data.Version,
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

	h.fanOut.FanOut(ctx, []string{data.NewOwnerID}, group.StateChangedPayload{
		Action: group.YouBecameOwner,
		Data: group.YouBecameOwnerData{
			GroupID: data.GroupID,
			Version: data.Version,
		},
	})

	h.fanOutToRemainingMembers(ctx, env.ID, data.GroupID, []string{data.NewOwnerID}, group.StateChangedPayload{
		Action: group.OwnershipTransferred,
		Data: group.OwnershipTransferredData{
			GroupID:         data.GroupID,
			NewOwnerID:      data.NewOwnerID,
			PreviousOwnerID: data.PreviousOwnerID,
			Version:         data.Version,
		},
	})
	return nil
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

func knownGroupAction(action string) bool {
	switch action {
	case messaging.TypeGroupCreated,
		messaging.TypeGroupUpdated,
		messaging.TypeGroupSettingsUpdated,
		messaging.TypeGroupMemberAdded,
		messaging.TypeGroupMemberRemoved,
		messaging.TypeGroupMemberLeft,
		messaging.TypeGroupOwnershipTransferred,
		messaging.TypeGroupMemberRoleChanged,
		messaging.TypeGroupDeleted:
		return true
	default:
		return false
	}
}

var _ port.TopicHandler = (*Handler)(nil)
