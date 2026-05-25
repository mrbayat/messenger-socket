// Package deviceevents is the Cassandra-backed implementation of
// deviceeventstore.Repository — the persistence side of Phase 2 of
// the device-event substrate.
//
// One INSERT per call against the device_events table. Cassandra
// INSERT is upsert by default, so Kafka redelivery on transient
// consumer failure cannot corrupt the row — at worst it re-writes
// the same (device_id, device_seq) row with the same data.
//
// SCHEMA OWNERSHIP: this package owns the device_events table
// schema and creates it programmatically at startup via
// ensureSchema (called from NewRepository). Idempotent — CREATE
// TABLE IF NOT EXISTS leaves a pre-existing table unchanged.
// Same convention as cassandra.ensureKeyspace at the Client layer
// (auto-applied at startup; operators do not run a manual CQL
// step).
//
// Schema (in sync with this file's ensureSchema CQL — the .cql
// constant below IS the source of truth):
//
//	CREATE TABLE device_events (
//	    device_id  TEXT,
//	    user_id    TEXT,
//	    device_seq BIGINT,
//	    event_type TEXT,
//	    payload    BLOB,
//	    created_at TIMESTAMP,
//	    PRIMARY KEY (device_id, device_seq)
//	) WITH CLUSTERING ORDER BY (device_seq ASC) AND ...;
package deviceevents

import (
	"context"
	"fmt"
	"time"

	"github.com/gocql/gocql"

	"socket-gateway-service/internal/domain/deviceeventstore"
	"socket-gateway-service/internal/infrastructure/cassandra"
	"socket-gateway-service/pkg/logger"
)

// createTableCQL is the schema for device_events. Applied at
// startup via ensureSchema; idempotent.
//
//   - Partition key: device_id (every event for a device co-locates
//     on one replica set; replay scans are partition-bounded).
//   - Clustering: device_seq ASC (natural disk order matches dispatch
//     order; replay query is a forward scan, no in-memory sort).
//   - Compaction: TimeWindowCompactionStrategy, 1-day windows
//     (write-mostly + time-windowed reads; each window compacts
//     independently and drops wholesale when its TTL expires).
//   - default_time_to_live: 31_536_000 seconds (1 year). Bounds
//     storage growth without a separate cleanup job.
const createTableCQL = `CREATE TABLE IF NOT EXISTS device_events (
    device_id   TEXT,
    user_id     TEXT,
    device_seq  BIGINT,
    event_type  TEXT,
    payload     BLOB,
    created_at  TIMESTAMP,
    PRIMARY KEY (device_id, device_seq)
) WITH CLUSTERING ORDER BY (device_seq ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_size': 1,
      'compaction_window_unit': 'DAYS'
  }
  AND default_time_to_live = 31536000`

// insertCQL is the prepared statement template. Driver-side prepared-
// statement caching kicks in via session.Query(...) — gocql caches
// prepared statements per session by query text, so this constant
// is hashed once per session and reused for every call.
const insertCQL = `INSERT INTO device_events (
    device_id, user_id, device_seq, event_type, payload, created_at
) VALUES (?, ?, ?, ?, ?, ?)`

// selectAfterSeqCQL is the Phase 3 replay query. Clustering-key
// range scan within a single partition — fast, ordered, bounded.
// The schema's PRIMARY KEY (device_id, device_seq) with CLUSTERING
// ORDER BY (device_seq ASC) means this query is a straight
// forward-scan inside one partition; no cross-partition fan-out,
// no in-memory sort needed.
const selectAfterSeqCQL = `SELECT device_id, user_id, device_seq, event_type, payload, created_at
FROM device_events
WHERE device_id = ? AND device_seq > ?
ORDER BY device_seq ASC
LIMIT ?`

// Repository implements deviceeventstore.Repository on top of a
// gocql session.
type Repository struct {
	session *gocql.Session
}

// NewRepository wires the repository from the Cassandra Client
// wrapper AND ensures the device_events table exists.
//
// Table creation is idempotent (CREATE TABLE IF NOT EXISTS); a
// pre-existing table is left unchanged. Schema drift (e.g.,
// changed clustering order on a populated table) is NOT
// auto-reconciled — the operator handles that with a manual
// migration. This matches the cassandra.ensureKeyspace convention
// at the Client layer.
//
// Returns a non-nil error when the CREATE TABLE statement fails;
// the gateway's startup chain treats this as fatal so the cluster
// state is surfaced immediately rather than at the first INSERT.
func NewRepository(ctx context.Context, client *cassandra.Client) (*Repository, error) {
	session := client.Session()
	if err := ensureSchema(ctx, session); err != nil {
		return nil, err
	}
	return &Repository{session: session}, nil
}

// ensureSchema runs the table-creation CQL. Logs success at INFO so
// boot-time observability surfaces the schema-managed path. Returns
// a wrapped error on failure (preserves the original gocql error
// for diagnostics).
func ensureSchema(ctx context.Context, session *gocql.Session) error {
	if err := session.Query(createTableCQL).WithContext(ctx).Exec(); err != nil {
		return fmt.Errorf("device_events: ensure schema: %w", err)
	}
	logger.Info("device_events table ready",
		"category", "CASSANDRA",
		"subCategory", "DEVICE_EVENTS",
	)
	return nil
}

// SaveDeviceEvent inserts one row. Returns nil on success; non-nil
// on driver error, broker error, or context cancellation.
//
// CIPHERTEXT NEVER LOGGED. Logs carry routing/identification fields
// only (deviceID, deviceSeq, eventType) — Payload is opaque to this
// layer and absent from every log line.
func (r *Repository) SaveDeviceEvent(ctx context.Context, e deviceeventstore.Entity) error {
	err := r.session.Query(insertCQL,
		e.DeviceID,
		e.UserID,
		e.DeviceSeq,
		e.EventType,
		e.Payload,
		e.CreatedAt,
	).WithContext(ctx).Exec()
	if err != nil {
		logger.Error("device_events insert failed",
			"category", "CASSANDRA",
			"subCategory", "DEVICE_EVENTS",
			"deviceId", e.DeviceID,
			"deviceSeq", e.DeviceSeq,
			"eventType", e.EventType,
			"error", err.Error(),
		)
		return fmt.Errorf("device_events insert: %w", err)
	}
	return nil
}

// GetEventsAfterSeq runs the Phase 3 replay query: clustering-key
// range scan within one device partition, ordered ASC, capped at
// `limit` rows. Returns Entity slice or non-nil error on driver
// failure (the replay service treats non-nil errors as
// stay-in-SYNCING signals so the client retries via reconnect).
//
// Empty result is returned as an empty (non-nil) slice — the
// caller derives "end of replay" from len + the loadBatch
// limit+1 trick, not from a nil check.
//
// CIPHERTEXT NEVER LOGGED. Logs carry routing/identification
// fields only (deviceID, afterSeq, limit, returned count).
func (r *Repository) GetEventsAfterSeq(
	ctx context.Context,
	deviceID string,
	afterSeq int64,
	limit int,
) ([]deviceeventstore.Entity, error) {
	iter := r.session.Query(selectAfterSeqCQL, deviceID, afterSeq, limit).
		WithContext(ctx).
		Iter()

	// Capacity hint — most replays return at-or-near limit rows;
	// preallocating avoids slice-growth reallocations.
	out := make([]deviceeventstore.Entity, 0, limit)
	var (
		entDeviceID  string
		entUserID    string
		entDeviceSeq int64
		entEventType string
		entPayload   []byte
		entCreatedAt time.Time
	)
	for iter.Scan(
		&entDeviceID,
		&entUserID,
		&entDeviceSeq,
		&entEventType,
		&entPayload,
		&entCreatedAt,
	) {
		// Copy the payload slice — gocql reuses scan buffers across
		// iterations; without copying, every Entity in the result
		// would point at the same (last-row) underlying bytes.
		payloadCopy := make([]byte, len(entPayload))
		copy(payloadCopy, entPayload)

		out = append(out, deviceeventstore.Entity{
			DeviceID:  entDeviceID,
			UserID:    entUserID,
			DeviceSeq: entDeviceSeq,
			EventType: entEventType,
			Payload:   payloadCopy,
			CreatedAt: entCreatedAt,
		})
	}
	if err := iter.Close(); err != nil {
		logger.Error("device_events range scan failed",
			"category", "CASSANDRA",
			"subCategory", "DEVICE_EVENTS",
			"deviceId", deviceID,
			"afterSeq", afterSeq,
			"limit", limit,
			"error", err.Error(),
		)
		return nil, fmt.Errorf("device_events range scan: %w", err)
	}
	return out, nil
}

// Compile-time assertion: Repository satisfies the domain interface.
var _ deviceeventstore.Repository = (*Repository)(nil)
