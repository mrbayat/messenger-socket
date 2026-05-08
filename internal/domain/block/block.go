// Package block holds the gateway's block-graph domain types.
// Pure Go — no infrastructure imports.
package block

// UserBlockRecord is the cached payload shape produced by the upstream
// service that owns the block graph. The gateway only reads it (Phase
// 11 is read-only), so the only requirement on the struct shape is
// faithful JSON round-tripping.
//
// JSON tags use camelCase to match the cross-platform contract — the
// upstream writer is TypeScript and other readers (mobile, web) speak
// the same shape.
//
// BlockedAt is intentionally kept as `string` (ISO-8601) rather than
// time.Time:
//   - The field is unused by Phase 11's logic; parsing it on every
//     read would burn CPU for no gain.
//   - JSON round-trips identically either way.
//   - When a future feature needs time math, callers can parse at
//     point of use with time.Parse(time.RFC3339, r.BlockedAt).
type UserBlockRecord struct {
	BlockerID string `json:"blockerId"`
	BlockedID string `json:"blockedId"`
	BlockedAt string `json:"blockedAt"`
	IsActive  bool   `json:"isActive"`
}
