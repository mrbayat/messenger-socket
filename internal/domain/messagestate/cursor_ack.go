package messagestate

// CursorAck is one delivered or seen ack from one device.
//
// UserID is the user whose device acked; their my_* cursor moves.
// PeerID is the other participant, who sent the acked messages; their
// peer_* cursor moves (the ticks they see). MsgID is the newest
// acked message.
//
// SkipPeer leaves the peer's cursor untouched: only the user's own
// my_* cursor moves. Set on a seen ack when either side has read receipts
// disabled, so the sender gets no read tick.
type CursorAck struct {
	UserID   string
	DeviceID string
	PeerID   string
	ChatID   string
	MsgID    string
	SkipPeer bool
}

// MessageNew counts one newly arrived message for ReceiverID. MsgID
// is the server message id, never the client's.
type MessageNew struct {
	ReceiverID string
	ChatID     string
	MsgID      string
}
