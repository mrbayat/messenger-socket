package presence

import "github.com/matfa/api-gateway-websocket/internal/domain/chat"

// ActiveChatSession is the value object stored in the cache for a
// user's currently-open chat. JSON tags use camelCase to match the
// cross-platform contract — TypeScript services consuming the same
// Redis keys see fields exactly as their interfaces declare them.
//
// ChatType lives in the chat domain (moved out of presence in
// Phase 16) — this struct still belongs to presence because it tracks
// what conversation each user has *open*, which is presence state.
type ActiveChatSession struct {
	ChatID   string        `json:"chatId"`
	ChatType chat.ChatType `json:"chatType"`
}
