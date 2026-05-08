package presence

// ActiveChatSession is the value object stored in the cache for a
// user's currently-open chat. JSON tags use camelCase to match the
// cross-platform contract — TypeScript services consuming the same
// Redis keys see fields exactly as their interfaces declare them.
type ActiveChatSession struct {
	ChatID   string   `json:"chatId"`
	ChatType ChatType `json:"chatType"`
}
