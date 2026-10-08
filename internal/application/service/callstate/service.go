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
	"log/slog"
	"time"

	"socket-gateway-service/internal/application/cache/keys"
	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/call"
)

// DefaultCallTTL is the lifetime of a call-room state entry. It is the
// safety net for abandoned calls (caller crashed, callee never
// answered, neither side ever sent call:end). The TTL is the ultimate
// cleanup so abandoned rooms cannot accumulate and leak Redis memory.
const DefaultCallTTL = 24 * time.Hour

// CallMembersTTL is the lifetime of the call:members:{id} Hash. Applied
// on every AddCallMember as a sliding window (last writer wins on TTL),
// matching the call-room TTL so both keys age out together.
const CallMembersTTL = 24 * time.Hour

// Service is the canonical call.CallStateStore implementation.
// Stateless beyond the injected cache port.
type Service struct {
	cache      port.Cache
	roomTTL    time.Duration
	membersTTL time.Duration
}

// NewServiceWithTTL wires the service with explicit Redis key TTLs.
func NewServiceWithTTL(cache port.Cache, roomTTL, membersTTL time.Duration) *Service {
	if roomTTL <= 0 {
		roomTTL = DefaultCallTTL
	}
	if membersTTL <= 0 {
		membersTTL = CallMembersTTL
	}
	return &Service{cache: cache, roomTTL: roomTTL, membersTTL: membersTTL}
}

// CreateCall persists data under call:room:{callRoomID} with
// DefaultCallTTL. The value is the JSON encoding of CallSignalingData
// (the same shape the follow-up signaling events read back).
func (s *Service) CreateCall(ctx context.Context, callRoomID string, data call.CallSignalingData) error {
	value, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("callstate: marshal call %s: %w", callRoomID, err)
	}
	if err := s.cache.Set(ctx, keys.CallRoom(callRoomID), value, s.roomTTL); err != nil {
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
		slog.Warn("callstate: corrupt call entry; treating as missing", "call_room_id", callRoomID, "error", err.Error())
		return call.CallSignalingData{}, false, nil
	}
	return data, true, nil
}

// RequireCall reads the call state at call:room:{callRoomID}, asserting
// the room exists. Delegates to GetCall for the read + corrupt-entry
// handling; a miss is surfaced as call.ErrCallNotFound (wrapped with
// the room id) instead of a found flag, so callers needing an existing
// room get a single error to branch on with errors.Is.
func (s *Service) RequireCall(ctx context.Context, callRoomID string) (call.CallSignalingData, error) {
	data, found, err := s.GetCall(ctx, callRoomID)
	if err != nil {
		return call.CallSignalingData{}, err
	}
	if !found {
		return call.CallSignalingData{}, fmt.Errorf("callstate: call %s: %w", callRoomID, call.ErrCallNotFound)
	}
	return data, nil
}

// UpdateCallStatus transitions the call at call:room:{callRoomID} to
// status, leaving every other field of CallSignalingData untouched. A
// missing / expired / corrupt room surfaces call.ErrCallNotFound via
// RequireCall. Writing the status the call already has is a no-op — it
// skips the round-trip entirely, which also makes a double CALL_LEAVED
// cheap.
//
// TTL: the rewrite re-applies DefaultCallTTL rather than preserving the
// key's remaining lifetime, because the cache port exposes no TTL read.
// That matches AddCallMember's sliding-window policy, and a terminal
// room lingering up to one extra hour is harmless — every status gate
// already rejects it.
//
// NOT atomic: this is a read-modify-write over the whole record, so two
// concurrent writers race and the last one wins. The only caller today
// (CALL_LEAVED) writes a terminal status that any racing leaver agrees
// on, so the outcome converges. A future caller that needs a real
// compare-and-set has to go through cache.Eval with a Lua script.
func (s *Service) UpdateCallStatus(ctx context.Context, callRoomID string, status call.CallStatus) error {
	if !status.IsValid() {
		return fmt.Errorf("callstate: update call %s: invalid status %q", callRoomID, string(status))
	}
	data, err := s.RequireCall(ctx, callRoomID)
	if err != nil {
		return err
	}
	if data.Status == status {
		return nil
	}
	data.Status = status
	return s.CreateCall(ctx, callRoomID, data)
}

// RequireCallMember asserts the call room exists (via RequireCall) AND
// that deviceID is recorded as a member in the call:members:{callRoomID}
// Hash. Membership is checked with a single HEXISTS round-trip. A
// present room with an absent device field returns call.ErrNotCallMember
// (wrapped with the ids). Every failure branch is logged server-side.
func (s *Service) RequireCallMember(ctx context.Context, callRoomID, deviceID string) (call.CallSignalingData, error) {
	data, err := s.RequireCall(ctx, callRoomID)
	if err != nil {
		slog.Warn("callstate: require call member: call room not found", "call_room_id", callRoomID, "device_id", deviceID, "error", err.Error())
		return call.CallSignalingData{}, err
	}
	isMember, err := s.cache.HExists(ctx, keys.CallMembers(callRoomID), deviceID)
	if err != nil {
		slog.Warn("callstate: require call member: membership check failed", "call_room_id", callRoomID, "device_id", deviceID, "error", err.Error())
		return call.CallSignalingData{}, fmt.Errorf("callstate: check member of call %s: %w", callRoomID, err)
	}
	if !isMember {
		slog.Warn("callstate: require call member: device is not a member", "call_room_id", callRoomID, "device_id", deviceID)
		return call.CallSignalingData{}, fmt.Errorf("callstate: call %s device %s: %w", callRoomID, deviceID, call.ErrNotCallMember)
	}
	return data, nil
}

// AddCallMember records a participant device in the call:members:{callRoomID}
// Hash — field deviceID → value userID — and (re)applies CallMembersTTL.
// One pipelined round-trip via HSetWithExpire. Idempotent: re-adding the
// same device overwrites the field and refreshes the TTL.
func (s *Service) AddCallMember(ctx context.Context, callRoomID, deviceID, userID string) error {
	if err := s.cache.HSetWithExpire(ctx, keys.CallMembers(callRoomID), deviceID, userID, s.membersTTL); err != nil {
		return fmt.Errorf("callstate: add member to call %s: %w", callRoomID, err)
	}
	return nil
}

// claimDirectAcceptScript: KEYS[1] = call:members:{id}; ARGV = caller
// device, accepting device, accepting user, members TTL (ms).
// Returns 1 claimed, 2 already this device, 3 already another device.
const claimDirectAcceptScript = `
local all = redis.call('HGETALL', KEYS[1])
local other = false
for i = 1, #all, 2 do
  local dev, uid = all[i], all[i + 1]
  if dev ~= '' and uid ~= '' and dev ~= ARGV[1] then
    if dev == ARGV[2] then
      return 2
    end
    other = true
  end
end
if other then
  return 3
end
redis.call('HSET', KEYS[1], ARGV[2], ARGV[3])
redis.call('PEXPIRE', KEYS[1], ARGV[4])
return 1
`

// ClaimDirectAccept runs the check-and-record as one Lua script so two
// callee devices accepting concurrently cannot both win.
func (s *Service) ClaimDirectAccept(ctx context.Context, callRoomID, callerDeviceID, deviceID, userID string) (call.DirectAcceptClaim, error) {
	res, err := s.cache.Eval(ctx, claimDirectAcceptScript,
		[]string{keys.CallMembers(callRoomID)},
		[]any{callerDeviceID, deviceID, userID, s.membersTTL.Milliseconds()},
	)
	if err != nil {
		return 0, fmt.Errorf("callstate: claim direct accept on call %s: %w", callRoomID, err)
	}
	switch claim := call.DirectAcceptClaim(res); claim {
	case call.DirectAcceptClaimed, call.DirectAcceptAlreadyThisDevice, call.DirectAcceptAlreadyOtherDevice:
		return claim, nil
	default:
		return 0, fmt.Errorf("callstate: claim direct accept on call %s: unexpected script reply %d", callRoomID, res)
	}
}

// RemoveCallMember removes the deviceID field from the
// call:members:{callRoomID} Hash. HDEL is idempotent (removing an absent
// field is a no-op) and does NOT alter the key's TTL — the existing
// expiry is preserved (Redis auto-deletes the key when its last field
// is removed).
func (s *Service) RemoveCallMember(ctx context.Context, callRoomID, deviceID string) error {
	if err := s.cache.HDel(ctx, keys.CallMembers(callRoomID), deviceID); err != nil {
		return fmt.Errorf("callstate: remove member from call %s: %w", callRoomID, err)
	}
	return nil
}

// ListCallMembers reads the call:members:{callRoomID} Hash (HGETALL) and
// maps each field/value pair to CallMember{DeviceID: field, UserID: value}.
// Corrupt empty pairs are skipped defensively. A missing key yields a
// non-nil empty slice (HGetAll semantics).
//
// excludeDeviceID, when non-empty, drops the member with that device
// field from the result (e.g. the caller's own device on a broadcast).
func (s *Service) ListCallMembers(ctx context.Context, callRoomID, excludeDeviceID string) ([]call.CallMember, error) {
	raw, err := s.cache.HGetAll(ctx, keys.CallMembers(callRoomID))
	if err != nil {
		return nil, fmt.Errorf("callstate: list members of call %s: %w", callRoomID, err)
	}
	out := make([]call.CallMember, 0, len(raw))
	for deviceID, userID := range raw {
		if deviceID == "" || userID == "" {
			continue
		}
		if excludeDeviceID != "" && deviceID == excludeDeviceID {
			continue
		}
		out = append(out, call.CallMember{UserID: userID, DeviceID: deviceID})
	}
	return out, nil
}

// Compile-time assertion that Service satisfies the domain interface.
var _ call.CallStateStore = (*Service)(nil)
