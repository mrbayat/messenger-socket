package dragonfly

import (
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"time"

	"socket-gateway-service/internal/domain/routing"
)

// Key builders — the single place registry key names are formed.
func sessKey(s routing.SocketID) string { return "reg:sess:" + string(s) }
func userKey(u routing.UserID) string   { return "reg:user:" + string(u) }
func nodeKey(n routing.NodeID) string   { return "reg:node:" + string(n) }

func leaseKey(n routing.NodeID) string     { return "node:lease:" + string(n) }
func candidateKey(n routing.NodeID) string { return "reap:candidate:" + string(n) }
func reapLockKey(n routing.NodeID) string  { return "reap:lock:" + string(n) }

const nodeRegistryKey = "node:registry"

// sessionRecord is the JSON stored at reg:sess:{socketId}. Field names match
// what the Lua scripts read (epoch/socketId/nodeId) and are compact.
type sessionRecord struct {
	UserID          string            `json:"userId"`
	DeviceID        string            `json:"deviceId"`
	SocketID        string            `json:"socketId"`
	NodeID          string            `json:"nodeId"`
	Epoch           uint64            `json:"epoch"`
	ConnectedAt     int64             `json:"connectedAt"`
	LastHeartbeatAt int64             `json:"lastHeartbeatAt"`
	Meta            map[string]string `json:"meta,omitempty"`
}

func encodeRecord(s routing.Session) (string, error) {
	b, err := json.Marshal(sessionRecord{
		UserID:          string(s.UserID),
		DeviceID:        string(s.DeviceID),
		SocketID:        string(s.SocketID),
		NodeID:          string(s.NodeID),
		Epoch:           uint64(s.Epoch),
		ConnectedAt:     s.ConnectedAt.Unix(),
		LastHeartbeatAt: s.LastHeartbeatAt.Unix(),
		Meta:            s.Meta,
	})
	return string(b), err
}

func decodeRecord(b []byte) (routing.Session, error) {
	var r sessionRecord
	if err := json.Unmarshal(b, &r); err != nil {
		return routing.Session{}, err
	}
	return routing.NewSession(
		routing.UserID(r.UserID), routing.DeviceID(r.DeviceID), routing.SocketID(r.SocketID),
		routing.NodeID(r.NodeID), routing.Epoch(r.Epoch),
		time.Unix(r.ConnectedAt, 0), r.Meta,
	)
}

// nodeMember encodes the reg:node HASH value "userId|deviceId|epoch".
func nodeMember(s routing.Session) string {
	return string(s.UserID) + "|" + string(s.DeviceID) + "|" + strconv.FormatUint(uint64(s.Epoch), 10)
}

var errBadNodeMember = errors.New("dragonfly: malformed reg:node member")

// parseNodeMember rebuilds a reap-ready Session from a reg:node HASH entry
// (field=socketId, value="userId|deviceId|epoch") for the given dead node.
func parseNodeMember(deadNode routing.NodeID, socketID, member string) (routing.Session, error) {
	parts := strings.SplitN(member, "|", 3)
	if len(parts) != 3 {
		return routing.Session{}, errBadNodeMember
	}
	epoch, err := strconv.ParseUint(parts[2], 10, 64)
	if err != nil {
		return routing.Session{}, errBadNodeMember
	}
	// connectedAt is irrelevant for reaping; use a nonzero placeholder so the
	// domain constructor's validation passes.
	return routing.NewSession(
		routing.UserID(parts[0]), routing.DeviceID(parts[1]), routing.SocketID(socketID),
		deadNode, routing.Epoch(epoch), time.Unix(1, 0), nil,
	)
}
