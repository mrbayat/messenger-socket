// Package activechatsession is the application-layer service that
// tracks which chat each user currently has open. Storage is Redis,
// keyed per-user, with a TTL refreshed by the Refresh method. The
// service hides the cache layer from callers — features depending on
// "is the user looking at this chat right now?" speak to this service
// only.
//
// Onion: this package depends only on application ports (Cache) and
// domain types (presence.*). The Redis driver lives behind the cache
// adapter and never crosses this boundary.
package activechatsession

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/matfa/api-gateway-websocket/internal/application/cache/keys"
	"github.com/matfa/api-gateway-websocket/internal/application/port"
	"github.com/matfa/api-gateway-websocket/internal/domain/presence"
)

// TTL is the per-record cache lifetime applied to active-chat-session
// keys. Defining a distinct named type keeps the application package
// free of infrastructure-side config imports — the cmd composition
// root translates from config.ActiveChatSessionConfig.TTL into this
// type via Wire.
type TTL time.Duration

// ActiveChatSessionService is the reusable surface every feature
// consumes for active-chat tracking. The interface exists so future
// callers depend on the abstraction (and so a stub can be injected in
// tests once those land).
type ActiveChatSessionService interface {
	Activate(ctx context.Context, userID, chatID string, chatType presence.ChatType) error
	Deactivate(ctx context.Context, userID, chatID string, chatType presence.ChatType) error
	Refresh(ctx context.Context, userID, chatID string, chatType presence.ChatType) error
	IsActive(ctx context.Context, userID, chatID string, chatType presence.ChatType) (bool, error)
}

// Service is the canonical implementation. Per-method per-chat-type
// behaviour is a small switch — at three reserved types and one
// implemented type, a strategy map would be ceremony with no payoff.
// When real GROUP/CHANNEL semantics arrive (different keys, different
// payloads), the switch promotes to a typed dispatcher in one local
// change.
type Service struct {
	cache port.Cache
	ttl   time.Duration
}

// NewService wires the service from its two dependencies.
func NewService(cache port.Cache, ttl TTL) *Service {
	return &Service{cache: cache, ttl: time.Duration(ttl)}
}

// Activate marks chatID as the user's currently-open chat. The record
// expires automatically after the configured TTL; Refresh extends it.
//
// Single Redis round-trip (SET key value EX ttl). Idempotent: calling
// twice for the same chat just refreshes the TTL.
func (s *Service) Activate(ctx context.Context, userID, chatID string, chatType presence.ChatType) error {
	if err := validate(userID, chatID, chatType); err != nil {
		return err
	}
	switch chatType {
	case presence.ChatTypeDirect:
		body, err := json.Marshal(presence.ActiveChatSession{ChatID: chatID, ChatType: chatType})
		if err != nil {
			return fmt.Errorf("activechatsession: marshal: %w", err)
		}
		return s.cache.Set(ctx, keys.ActiveChatDirect(userID), body, s.ttl)
	default:
		return presence.ErrChatTypeNotSupported
	}
}

// Deactivate removes the user's active-chat record. Deleting a missing
// key is a successful no-op (matches Redis DEL semantics) — callers
// can call Deactivate freely without having to first check IsActive.
//
// chatID is currently unused for DIRECT but kept on the signature so a
// future compare-and-delete (only deactivate if the stored chatID
// matches) lands without an API change.
func (s *Service) Deactivate(ctx context.Context, userID, chatID string, chatType presence.ChatType) error {
	if err := validate(userID, chatID, chatType); err != nil {
		return err
	}
	switch chatType {
	case presence.ChatTypeDirect:
		return s.cache.Delete(ctx, keys.ActiveChatDirect(userID))
	default:
		return presence.ErrChatTypeNotSupported
	}
}

// Refresh resets the TTL on the user's active-chat record. Returns
// ErrSessionNotActive if the record has already expired — callers
// branch on it via errors.Is to distinguish "session refreshed" from
// "session expired before refresh arrived". Single round-trip
// (EXPIRE), no read-modify-write race.
func (s *Service) Refresh(ctx context.Context, userID, chatID string, chatType presence.ChatType) error {
	if err := validate(userID, chatID, chatType); err != nil {
		return err
	}
	switch chatType {
	case presence.ChatTypeDirect:
		existed, err := s.cache.Expire(ctx, keys.ActiveChatDirect(userID), s.ttl)
		if err != nil {
			return err
		}
		if !existed {
			return presence.ErrSessionNotActive
		}
		return nil
	default:
		return presence.ErrChatTypeNotSupported
	}
}

// IsActive reports whether chatID is the user's currently-open chat.
// Returns false on a clean miss; surfaces an error on cache backend
// failures or on payload-corruption hits (a partial / non-JSON value
// indicates a real problem and the caller deserves to know).
//
// Single round-trip (GET).
func (s *Service) IsActive(ctx context.Context, userID, chatID string, chatType presence.ChatType) (bool, error) {
	if err := validate(userID, chatID, chatType); err != nil {
		return false, err
	}
	switch chatType {
	case presence.ChatTypeDirect:
		raw, found, err := s.cache.Get(ctx, keys.ActiveChatDirect(userID))
		if err != nil {
			return false, err
		}
		if !found {
			return false, nil
		}
		var session presence.ActiveChatSession
		if err := json.Unmarshal(raw, &session); err != nil {
			return false, fmt.Errorf("activechatsession: corrupt payload: %w", err)
		}
		return session.ChatID == chatID, nil
	default:
		return false, presence.ErrChatTypeNotSupported
	}
}

// validate runs the boundary checks every method needs. Centralising
// keeps the per-method bodies focused on storage logic.
func validate(userID, chatID string, chatType presence.ChatType) error {
	if userID == "" {
		return presence.ErrEmptyUserID
	}
	if chatID == "" {
		return presence.ErrEmptyChatID
	}
	if !chatType.IsValid() {
		return presence.ErrChatTypeNotSupported
	}
	return nil
}
