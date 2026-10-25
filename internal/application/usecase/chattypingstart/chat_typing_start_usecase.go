// Package chattypingstart is the application-layer orchestration for
// the CHAT_TYPING_START socket event.
//
// This use case owns the inbound DTO (with its messageType branch),
// the sender identity, the outbound payload shape, and delivery:
// DIRECT → RouteToUser(receiver); GROUP → GetGroupMemberIDs (excluding
// the sender) then RouteToUsers.
//
// Onion: depends only on application-layer ports/services and domain
// types. Socket.IO types never reach this package.
package chattypingstart

import (
	"context"

	"socket-gateway-service/internal/application/response"
	"socket-gateway-service/internal/application/routing/dispatcher"
	"socket-gateway-service/internal/application/service/groupinfo"
	"socket-gateway-service/internal/application/socketsession"
	"socket-gateway-service/internal/domain/chat"
	"socket-gateway-service/internal/domain/chat/chatevent"
	"socket-gateway-service/internal/domain/event"
)

// UseCase is the interface the handler depends on.
type UseCase interface {
	Handle(ctx context.Context, socketID string, req Request) error
}

// Service is the canonical implementation.
type Service struct {
	dispatch dispatcher.Dispatcher
	sessions socketsession.SocketSessionStore
	groups   groupinfo.GroupInfoService
}

// NewService wires the use case from its ports.
func NewService(
	dispatch dispatcher.Dispatcher,
	sessions socketsession.SocketSessionStore,
	groups groupinfo.GroupInfoService,
) *Service {
	return &Service{dispatch: dispatch, sessions: sessions, groups: groups}
}

// Handle validates the inbound payload (applying the MessageType
// default in place), then routes CHAT_TYPING_START to the recipients.
// Returns silently on validation failure or missing-session so the
// fire-and-forget client contract holds.
func (s *Service) Handle(ctx context.Context, socketID string, req Request) error {
	if err := req.Validate(); err != nil {
		// TODO(observability): increment an invalid-payload metric so
		// malformed clients are visible without logging here.
		return nil
	}
	// Identity from the per-socket session store. Auth middleware
	// guarantees an entry by the time this runs; !ok branch is
	// defensive against the disconnect-cleanup race.
	session, ok := s.sessions.Get(socketID)
	if !ok {
		return nil
	}
	senderID := session.UserID
	payload := response.Success(event.ChatTypingStart, chatevent.ChatTypingStartEvent{
		ChatID:      req.ChatID,
		SenderID:    senderID,
		ChatType:    req.ChatType,
		MessageType: req.MessageType,
	})

	switch req.ChatType {
	case chat.ChatTypeDirect:
		return s.dispatch.RouteToUser(ctx, req.ReceiverID, payload)
	case chat.ChatTypeGroup:
		memberIDs, err := s.groups.GetGroupMemberIDs(ctx, req.ChatID, senderID)
		if err != nil {
			return err
		}
		if len(memberIDs) == 0 {
			return nil
		}
		return s.dispatch.RouteToUsers(ctx, memberIDs, payload)
	default:
		// CHANNEL (and any future type) is not fan-out yet.
		return nil
	}
}
