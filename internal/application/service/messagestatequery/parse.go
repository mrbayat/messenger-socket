package messagestatequery

import (
	"sort"
	"strings"

	domain "socket-gateway-service/internal/domain/messagestate"
)

func parseCursors(fields map[string]string) []domain.ChatMessageState {
	byChat := make(map[string]domain.ChatMessageState, len(fields))
	for field, value := range fields {
		kind, chatID, ok := strings.Cut(field, ":")
		if !ok || chatID == "" {
			continue
		}
		cur := byChat[chatID]
		cur.ChatID = chatID
		switch kind {
		case "seen":
			cur.LastSeenMsgID = value
		case "delivered":
			cur.LastDeliveredMsgID = value
		default:
			continue
		}
		byChat[chatID] = cur
	}

	out := make([]domain.ChatMessageState, 0, len(byChat))
	for _, cur := range byChat {
		out = append(out, cur)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ChatID < out[j].ChatID })
	return out
}
