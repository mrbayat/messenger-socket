// Package identity provides the stable per-process node id and the derived
// inbox channel names. A node id is fixed for the process lifetime and unique
// across the fleet.
package identity

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"strconv"

	"socket-gateway-service/internal/application/routing/port"
	"socket-gateway-service/internal/domain/routing"
)

// NodeIdentity implements port.NodeIdentity.
type NodeIdentity struct {
	id       routing.NodeID
	shards   int
	channels []string
}

// New builds the identity. If configuredID is empty, it derives
// "{hostname}-{8 hex}". shards must be >= 1 (validated upstream).
func New(configuredID string, shards int) (*NodeIdentity, error) {
	if shards < 1 {
		return nil, fmt.Errorf("identity: shards must be >= 1")
	}
	id := configuredID
	if id == "" {
		host, _ := os.Hostname()
		if host == "" {
			host = "node"
		}
		var b [4]byte
		if _, err := rand.Read(b[:]); err != nil {
			return nil, fmt.Errorf("identity: random suffix: %w", err)
		}
		id = host + "-" + hex.EncodeToString(b[:])
	}
	n := &NodeIdentity{id: routing.NodeID(id), shards: shards}
	n.channels = make([]string, shards)
	for i := range shards {
		n.channels[i] = inboxChannel(n.id, i)
	}
	return n, nil
}

func inboxChannel(id routing.NodeID, shard int) string {
	return "inbox:" + string(id) + ":" + strconv.Itoa(shard)
}

// NodeID returns the stable node id.
func (n *NodeIdentity) NodeID() routing.NodeID { return n.id }

// ShardCount returns the number of inbox shards.
func (n *NodeIdentity) ShardCount() int { return n.shards }

// InboxChannel returns the channel name for a shard (bounded to range).
func (n *NodeIdentity) InboxChannel(shard int) string {
	if shard < 0 || shard >= n.shards {
		shard = 0
	}
	return n.channels[shard]
}

// InboxChannels returns all of this node's inbox channels.
func (n *NodeIdentity) InboxChannels() []string { return n.channels }

// ChannelFor computes the channel name for an arbitrary node+shard (used by
// the publisher to address a DESTINATION node's inbox).
func ChannelFor(node routing.NodeID, shard int) string { return inboxChannel(node, shard) }

var _ port.NodeIdentity = (*NodeIdentity)(nil)
