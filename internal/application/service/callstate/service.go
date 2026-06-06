// Package callstate is the application-layer service that persists
// ephemeral call-signaling state in the cache. It is the single owner
// of the call-room key format (via keys.CallRoom) and the call-room
// TTL policy — handlers never touch the cache directly.
//
// Onion: depends on the application Cache port and the call-domain
// types only. The Redis driver and JSON codec live behind the cache
// adapter and never cross this boundary.
package callstate

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/call"
	"socket-gateway-service/pkg/logger"
)

// DefaultCallTTL is the lifetime of a call-room state entry. It is the
// safety net for abandoned calls (caller crashed, callee never
// answered, neither side ever sent call:end). Future explicit
// answer/reject/end flows update or delete the state earlier; the TTL
// is the ultimate cleanup so abandoned rooms cannot accumulate and
// leak Redis memory.
const DefaultCallTTL = 1 * time.Hour

// CallMembersTTL is the lifetime of the call:members:{id} SET. Applied
// on every AddCallMember as a sliding window (last writer wins on TTL),
// matching the call-room TTL so both keys age out together.
const CallMembersTTL = 1 * time.Hour

// Service is the canonical call.CallStateStore implementation.
// Stateless beyond the injected cache port.
type Service struct {
	cache port.Cache
}

// NewService wires the service from its single dependency.
func NewService(cache port.Cache) *Service {
	return &Service{cache: cache}
}

// CreateCall persists data under call:room:{callRoomID} with
// DefaultCallTTL. The value is the JSON encoding of CallSignalingData
// (the same shape the follow-up signaling events read back).
func (s *Service) CreateCall(ctx context.Context, callRoomID string, data call.CallSignalingData) error {
	value, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("callstate: marshal call %s: %w", callRoomID, err)
	}
	if err := s.cache.Set(ctx, keys.CallRoom(callRoomID), value, DefaultCallTTL); err != nil {
		return fmt.Errorf("callstate: persist call %s: %w", callRoomID, err)
	}
	return nil
}

// GetCall reads the call state at call:room:{callRoomID}. A clean
// miss returns (zero, false, nil). A corrupt / unparseable entry is
// also treated as a miss (logged, then false) so the caller surfaces
// "call not found" instead of an internal error.
func (s *Service) GetCall(ctx context.Context, callRoomID string) (call.CallSignalingData, bool, error) {
	raw, found, err := s.cache.Get(ctx, keys.CallRoom(callRoomID))
	if err != nil {
		return call.CallSignalingData{}, false, fmt.Errorf("callstate: get call %s: %w", callRoomID, err)
	}
	if !found {
		return call.CallSignalingData{}, false, nil
	}
	var data call.CallSignalingData
	if err := json.Unmarshal(raw, &data); err != nil {
		// Corrupt entry — treat as missing so the caller responds with
		// the categorical "not found" rather than an internal error.
		logger.Warn("callstate: corrupt call entry; treating as missing", "call_room_id", callRoomID, "error", err.Error())
		return call.CallSignalingData{}, false, nil
	}
	return data, true, nil
}

// UpdateCallStatus transitions an existing call's status. Reads the
// current state, mutates the status, and re-writes with DefaultCallTTL.
// A miss (expired between read and write) or a corrupt entry is a
// no-op — there is no call left to transition.
func (s *Service) UpdateCallStatus(ctx context.Context, callRoomID string, status call.CallStatus) error {
	data, found, err := s.GetCall(ctx, callRoomID)
	if err != nil {
		return err
	}
	if !found {
		return nil
	}

	data.CallStatus = status

	value, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("callstate: marshal call %s: %w", callRoomID, err)
	}
	if err := s.cache.Set(ctx, keys.CallRoom(callRoomID), value, DefaultCallTTL); err != nil {
		return fmt.Errorf("callstate: update status for call %s: %w", callRoomID, err)
	}
	return nil
}

// AddCallMember adds userID to the call:members:{callRoomID} SET and
// (re)applies CallMembersTTL. SADD is idempotent (re-adding a member is
// a no-op server-side). SADD + EXPIRE are two round-trips; the brief
// gap is acceptable — the EXPIRE lands microseconds after the SADD, and
// a missing TTL would at worst be re-applied on the next AddCallMember.
func (s *Service) AddCallMember(ctx context.Context, callRoomID, userID string) error {
	key := keys.CallMembers(callRoomID)
	if err := s.cache.SAdd(ctx, key, userID); err != nil {
		return fmt.Errorf("callstate: add member to call %s: %w", callRoomID, err)
	}
	if _, err := s.cache.Expire(ctx, key, CallMembersTTL); err != nil {
		return fmt.Errorf("callstate: set members TTL for call %s: %w", callRoomID, err)
	}
	return nil
}

// RemoveCallMember removes userID from the call:members:{callRoomID}
// SET. SREM is idempotent (removing an absent member is a no-op) and
// does NOT alter the key's TTL — the existing expiry is preserved.
func (s *Service) RemoveCallMember(ctx context.Context, callRoomID, userID string) error {
	if err := s.cache.SRem(ctx, keys.CallMembers(callRoomID), userID); err != nil {
		return fmt.Errorf("callstate: remove member from call %s: %w", callRoomID, err)
	}
	return nil
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.CallStateStore = (*Service)(nil)
