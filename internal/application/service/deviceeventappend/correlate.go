// Package deviceeventappend holds the shared DeviceEventStore
// AppendBatch call used by every persist path: one RPC for all
// entries, then a strict one-to-one check of the response against the
// request so callers can stamp each target with its store-assigned
// device_seq by index.
//
// Callers still build their own entries (payload marshal, user_id,
// idempotency key) and own the mapping from events back to targets.
package deviceeventappend

import (
	"context"
	"fmt"

	"socket-gateway-service/internal/application/port"
	"socket-gateway-service/internal/domain/deviceeventstore"
)

// Correlate appends entries in ONE AppendBatch call and returns the
// store's events in request order, verified one-to-one: same length,
// and events[i].DeviceID == entries[i].DeviceID for every i.
//
// No entries → (nil, nil) without an RPC. Any error (RPC failure or a
// mismatched response) means nothing may be acked or emitted. Errors
// are unprefixed; callers add their own context.
func Correlate(
	ctx context.Context,
	store port.DeviceEventStoreClient,
	entries []deviceeventstore.AppendEntry,
) ([]deviceeventstore.AppendedEvent, error) {
	if len(entries) == 0 {
		return nil, nil
	}

	events, err := store.AppendBatch(ctx, entries)
	if err != nil {
		return nil, fmt.Errorf("append batch: %w", err)
	}
	if len(events) != len(entries) {
		return nil, fmt.Errorf("append batch returned %d events for %d entries", len(events), len(entries))
	}
	for i := range entries {
		if events[i].DeviceID != entries[i].DeviceID {
			return nil, fmt.Errorf("append batch event %d is for device %q, want %q",
				i, events[i].DeviceID, entries[i].DeviceID)
		}
	}
	return events, nil
}
