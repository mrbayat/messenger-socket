// Package groupavatarevents is the Kafka consumer for
// TopicGroupProfilePictureEvents (group.profile-picture.events), the
// file-manager-service transactional-outbox topic for group avatar
// changes. One topic, two action variants:
//
//   - group_avatar.updated → a new group picture was swapped in
//   - group_avatar.deleted → the group's picture was removed
//
// Both variants share the same inbound shape (see
// messaging.GroupAvatarEventData: groupId, the acting user, and a
// log-correlation-only fileId; the producer's storage-internal fields are deliberately not
// mapped, so MinIO object keys never reach gateway logs or socket
// payloads). The socket payload carries groupId, the acting user
// (updatedBy / deletedBy) and the change's systemMessageId (TIMEUUID) —
// clients re-fetch the picture through the file-manager download
// endpoint.
//
// Delivery reuses the shared group:state:changed socket event, exactly
// like the groupevent consumer: the handler loads the active roster
// (GetGroupMemberIDs) and delegates fan-out to group.StateChangedFanOut
// with the group.avatar_updated / group.avatar_deleted client actions,
// so clients discriminate via payload.action with no new socket event.
//
// Onion: depends on the fan-out port, GroupInfoService, and domain
// types. Sarama types never reach this package — kafka.ConsumerRunner
// strips them before calling Handle.
package groupavatarevents

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/domain/group"
	"socket-gateway-service/internal/domain/messaging"
)

const component = "group-avatar-events"

// Handler implements port.TopicHandler for group.profile-picture.events.
type Handler struct {
	fanOut  group.StateChangedFanOut
	members groupinfo.GroupInfoService
}

// NewHandler wires the handler from the group state-changed fan-out
// and the cache-first group roster reader. Returns *Handler (not the
// interface) per the project's Wire convention.
func NewHandler(
	fanOut group.StateChangedFanOut,
	members groupinfo.GroupInfoService,
) *Handler {
	return &Handler{fanOut: fanOut, members: members}
}

// Topic returns the Kafka topic this handler consumes.
func (*Handler) Topic() string { return messaging.TopicGroupProfilePictureEvents }

// Handle decodes one KafkaEnvelope. Decode failures return an error so
// the runner records them (same contract as groupevent); a missing
// groupId or an unknown action is logged and skipped so a poison
// message is never endlessly reprocessed. Fan-out is best-effort and
// Handle still returns nil after a successful decode of an implemented
// action.
func (h *Handler) Handle(ctx context.Context, value []byte) error {
	env, err := messaging.DecodeEnvelope[messaging.GroupAvatarEventData](value)
	if err != nil {
		logkit.Error(ctx, "failed to decode Kafka group avatar event", err,
			logkit.Component(component),
		)
		return fmt.Errorf("group.profile-picture.events: decode envelope: %w", err)
	}

	slog.InfoContext(ctx, "Kafka group avatar event received",
		slog.String("envelope_id", env.ID),
		slog.String("event.action", env.Action),
		slog.Time("event.timestamp", env.Timestamp),
		slog.String("metadata.service", env.Metadata.Service),
		slog.String("group_id", env.Data.GroupID),
		slog.String("file_id", env.Data.FileID),
		logkit.Component(component),
	)

	if env.Data.GroupID == "" {
		slog.WarnContext(ctx, "Kafka group avatar event missing groupId, skipping",
			slog.String("envelope_id", env.ID),
			slog.String("event.action", env.Action),
			logkit.Component(component),
		)
		return nil
	}

	switch env.Action {
	case messaging.ActionGroupAvatarUpdated:
		h.fanOutToActiveMembers(ctx, env, group.StateChangedPayload{
			Action: group.AvatarUpdated,
			Data: group.AvatarUpdatedData{
				GroupID:         env.Data.GroupID,
				UpdatedBy:       env.Data.UpdatedBy,
				SystemMessageID: env.Data.SystemMessageID,
			},
		})
		return nil
	case messaging.ActionGroupAvatarDeleted:
		h.fanOutToActiveMembers(ctx, env, group.StateChangedPayload{
			Action: group.AvatarDeleted,
			Data: group.AvatarDeletedData{
				GroupID:         env.Data.GroupID,
				DeletedBy:       env.Data.DeletedBy,
				SystemMessageID: env.Data.SystemMessageID,
			},
		})
		return nil
	default:
		// Unknown action — the topic can grow variants without a
		// gateway change; log a warning and skip, do not crash.
		slog.WarnContext(ctx, "Kafka group avatar event unknown action, skipping",
			slog.String("envelope_id", env.ID),
			slog.String("event.action", env.Action),
			slog.String("group_id", env.Data.GroupID),
			logkit.Component(component),
		)
		return nil
	}
}

// fanOutToActiveMembers loads the active roster and pushes payload to
// every member. Roster lookup failures are logged and swallowed (same
// contract as the groupevent fan-outs).
func (h *Handler) fanOutToActiveMembers(ctx context.Context, env messaging.KafkaEnvelope[messaging.GroupAvatarEventData], payload group.StateChangedPayload) {
	memberIDs, err := h.members.GetGroupMemberIDs(ctx, env.Data.GroupID, "")
	if err != nil {
		logkit.Error(ctx, "failed to load group members for avatar fan-out", err,
			slog.String("envelope_id", env.ID),
			slog.String("group_id", env.Data.GroupID),
			slog.String("event.action", payload.Action),
			logkit.Component(component),
		)
		return
	}
	if len(memberIDs) == 0 {
		return
	}
	h.fanOut.FanOut(ctx, memberIDs, payload)
}

var _ port.TopicHandler = (*Handler)(nil)
