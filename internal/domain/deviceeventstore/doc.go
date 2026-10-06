// Package deviceeventstore is the domain layer for device-event
// persistence through the external device-event-store service over
// gRPC.
//
// This package defines the clean-Go shapes the DeviceEventStoreClient
// port speaks:
//
//   - AppendEntry / AppendedEvent: one row to persist via AppendBatch
//     and the store-assigned device_seq returned for it.
//   - Entity: the stored-row shape returned by LoadBatch and projected
//     onto the realtime wire by replay.
//
// Pure Go — no infrastructure imports.
//
// Why a separate package: persistence has its own concerns (schema,
// serialization, retention) distinct from the substrate envelope.
// The substrate's deviceevent.DeviceEvent is the on-the-wire-to-the-
// client transport shape; this package's shapes are the storage /
// cross-service shapes. Keeping them separate means the wire
// contract can evolve without touching persistence and vice versa.
package deviceeventstore
