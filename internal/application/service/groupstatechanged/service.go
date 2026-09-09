// Package groupstatechanged is the application-layer fan-out for
// group:state:changed. The groupevent Kafka handler decodes the
// envelope and, for implemented actions, calls FanOut; this package
// owns RouteToUsers delivery to every listed member.
//
// One socket event name covers every group-management Kafka action.
// The client discriminates via payload.action (group.created, …).
//
// Onion: depends on Dispatcher and domain types. Kafka topic names
// never reach this package.
package groupstatechanged

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/domain/event"
	"socket-gateway-service/internal/domain/group"
)

const component = "group-state-changed"

// Service is the canonical group.StateChangedFanOut implementation.
type Service struct {
	dispatch dispatcher.Dispatcher
}

// NewService wires the fan-out from the directed-routing facade.
func NewService(dispatch dispatcher.Dispatcher) *Service {
	return &Service{dispatch: dispatch}
}

// FanOut emits group:state:changed {action, data} to every live
// session of each memberID. Empty action, no usable member IDs, or
// route errors are logged and swallowed — never an error return,
// never a panic.
func (s *Service) FanOut(ctx context.Context, memberIDs []string, payload group.StateChangedPayload) {
	action := strings.TrimSpace(payload.Action)
	if action == "" {
		slog.Warn("group:state:changed fan-out missing action; dropping",
			"category", "KAFKA_CONSUMER", "sub_category", "group:state:changed")
		return
	}

	recipients := uniqueMemberIDs(memberIDs)
	if len(recipients) == 0 {
		slog.Warn("group:state:changed fan-out has no memberIds; dropping",
			"category", "KAFKA_CONSUMER", "sub_category", "group:state:changed",
			"action", action)
		return
	}

	fmt.Println("AAAAAAAAAAAAAAaaa", action, payload.Data)
	msg := response.Success(event.GroupStateChanged, group.StateChangedPayload{
		Action: action,
		Data:   payload.Data,
	})
	if err := s.dispatch.RouteToUsers(ctx, recipients, msg); err != nil {
		slog.Error("group:state:changed fan-out: route to members failed",
			"category", "KAFKA_CONSUMER", "sub_category", "group:state:changed",
			"action", action,
			"member_count", len(recipients),
			"component", component,
			"err", err)
	}
}

func uniqueMemberIDs(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		out = append(out, id)
	}
	return out
}

var _ group.StateChangedFanOut = (*Service)(nil)
