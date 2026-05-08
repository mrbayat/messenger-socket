package account

import (
	"context"
	"encoding/json"

	"github.com/matfa/api-gateway-websocket/internal/application/port"
)

// fetchJSON reads key from cache and unmarshals the bytes into a value
// of type T.
//
// It encodes Phase 8's graceful-degradation contract:
//   - clean miss (found=false, err=nil): return zero, false, nil
//   - cache backend error: return zero, false, nil — caller falls
//     through to the source of truth (gRPC). A future phase wires the
//     logger here so silent degradation is observable.
//   - hit but unmarshal fails: same as backend error — fall through.
//   - hit and unmarshal ok: return value, true, nil.
//
// Generic and codec-agnostic to the cache layer: any future cache-first
// service (groups, contacts, ...) reuses this helper unchanged.
func fetchJSON[T any](ctx context.Context, c port.Cache, key string) (T, bool) {
	var zero T
	raw, found, err := c.Get(ctx, key)
	if err != nil || !found {
		return zero, false
	}
	var v T
	if err := json.Unmarshal(raw, &v); err != nil {
		return zero, false
	}
	return v, true
}
