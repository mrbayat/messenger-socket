package identify

import (
	"context"
	"log/slog"
	"time"

	"github.com/matfagroup/otelkit/logkit"

	"socket-gateway-service/internal/application/port"
)

// chatStatesTimeout bounds the IDENTIFY read. A cold cache makes the
// server hydrate from Cassandra first, so this is looser than the ack
// path's duplicate check. It must still stay well under the time a
// client waits for IDENTIFY_ACK. A timeout counts against the shared
// message-state breaker, like any other failure.
const chatStatesTimeout = 3 * time.Second

// fetchChatStates returns the chats to inline in IDENTIFY_ACK and the
// token the client sends next time. On any error it returns no chats
// and the client's own token, so the next IDENTIFY asks for the same
// window again.
func fetchChatStates(ctx context.Context, client port.ChatStateClient, userID string, updatedAfterMs int64) ([]IdentifyAckChatState, int64) {
	ctx, cancel := context.WithTimeout(ctx, chatStatesTimeout)
	defer cancel()

	page, err := client.GetChatStates(ctx, userID, updatedAfterMs)
	if err != nil {
		slog.WarnContext(ctx, "identify: chat states fetch failed; IDENTIFY_ACK carries no chats and the client's token",
			slog.String("user_id", userID),
			slog.Int64("updated_after_ms", updatedAfterMs),
			slog.Any("err", err),
			logkit.Component("identify"),
		)
		return []IdentifyAckChatState{}, updatedAfterMs
	}

	out := make([]IdentifyAckChatState, 0, len(page.States))
	for _, st := range page.States {
		pinned := st.PinnedMsgIDs
		if pinned == nil {
			pinned = []string{}
		}
		out = append(out, IdentifyAckChatState{
			ChatID:             st.ChatID,
			PeerSeenMsgID:      st.PeerSeenMsgID,
			PeerDeliveredMsgID: st.PeerDeliveredMsgID,
			MySeenMsgID:        st.MySeenMsgID,
			MyDeliveredMsgID:   st.MyDeliveredMsgID,
			UnreadCount:        st.UnreadCount,
			PinnedMsgIDs:       pinned,
			Locked:             st.Locked,
			Archived:           st.Archived,
			Pinned:             st.Pinned,
		})
	}
	return out, page.NextUpdatedAfterMs
}
