// Package devicecheckpoint is the Cassandra-backed implementation
// of devicecheckpoint.Repository — single-row-per-device
// checkpoint of the substrate's allocated device_seq at disconnect.
//
// SCHEMA OWNERSHIP: this package owns the device_seq_checkpoint
// table schema and creates it programmatically at startup via
// ensureSchema (called from NewRepository). Idempotent — CREATE
// TABLE IF NOT EXISTS leaves a pre-existing table unchanged. Same
// convention as the device_events repository and the
// cassandra.ensureKeyspace at the Client layer.
//
// Schema (source of truth — keep in sync with the createTableCQL
// constant below):
//
//	CREATE TABLE device_seq_checkpoint (
//	    device_id        TEXT PRIMARY KEY,
//	    last_device_seq  BIGINT,
//	    checkpointed_at  TIMESTAMP
//	);
//
// No TTL, no compaction override — defaults are appropriate for a
// small upsert-only table with at most one row per device. The
// PK-only model means INSERT is unconditionally upsert; the
// disconnect handler can call Upsert on every disconnect without
// needing to read-then-write.
package devicecheckpoint

import (
	"context"
	"fmt"

	"github.com/gocql/gocql"

	"socket-gateway-service/internal/domain/devicecheckpoint"
	"socket-gateway-service/internal/infrastructure/cassandra"
	"socket-gateway-service/pkg/logger"
)

// createTableCQL is the schema for device_seq_checkpoint. Applied
// at startup via ensureSchema; idempotent.
//
// Single-row-per-device by PRIMARY KEY (device_id). Reads + writes
// hit one partition, one row — about as cheap as Cassandra gets.
// Default compaction (STCS) is appropriate: low row count, no
// time-window dimension, frequent overwrites.
const createTableCQL = `CREATE TABLE IF NOT EXISTS device_seq_checkpoint (
    device_id        TEXT PRIMARY KEY,
    last_device_seq  BIGINT,
    checkpointed_at  TIMESTAMP
)`

// upsertCQL is the prepared statement template. Cassandra INSERT is
// upsert by default — repeated calls for the same device_id
// overwrite the prior row, which is exactly the per-disconnect
// semantic.
const upsertCQL = `INSERT INTO device_seq_checkpoint (
    device_id, last_device_seq, checkpointed_at
) VALUES (?, ?, ?)`

// Repository implements devicecheckpoint.Repository on top of a
// gocql session.
type Repository struct {
	session *gocql.Session
}

// NewRepository wires the repository from the Cassandra Client
// wrapper AND ensures the device_seq_checkpoint table exists.
//
// Table creation is idempotent (CREATE TABLE IF NOT EXISTS); a
// pre-existing table is left unchanged. Schema drift is NOT
// auto-reconciled — operators handle that with a manual migration
// (same convention as device_events).
//
// Returns a non-nil error when the CREATE TABLE statement fails;
// the gateway's startup chain treats this as fatal so the cluster
// state is surfaced immediately rather than at the first Upsert.
func NewRepository(ctx context.Context, client *cassandra.Client) (*Repository, error) {
	session := client.Session()
	if err := ensureSchema(ctx, session); err != nil {
		return nil, err
	}
	return &Repository{session: session}, nil
}

// ensureSchema runs the table-creation CQL. Logs success at INFO so
// boot-time observability surfaces the schema-managed path.
func ensureSchema(ctx context.Context, session *gocql.Session) error {
	if err := session.Query(createTableCQL).WithContext(ctx).Exec(); err != nil {
		return fmt.Errorf("device_seq_checkpoint: ensure schema: %w", err)
	}
	logger.Info("device_seq_checkpoint table ready",
		"category", "CASSANDRA",
		"subCategory", "DEVICE_SEQ_CHECKPOINT",
	)
	return nil
}

// Upsert writes one checkpoint row. Returns nil on success;
// non-nil on driver / transport failure.
//
// Logs failures with deviceID + seq + timestamp for triage. The
// caller treats failures as best-effort — see the package doc-
// comment for the recovery story.
func (r *Repository) Upsert(ctx context.Context, cp devicecheckpoint.Checkpoint) error {
	err := r.session.Query(upsertCQL,
		cp.DeviceID,
		cp.LastDeviceSeq,
		cp.CheckpointedAt,
	).WithContext(ctx).Exec()
	if err != nil {
		logger.Error("device_seq_checkpoint upsert failed",
			"category", "CASSANDRA",
			"subCategory", "DEVICE_SEQ_CHECKPOINT",
			"deviceId", cp.DeviceID,
			"lastDeviceSeq", cp.LastDeviceSeq,
			"error", err.Error(),
		)
		return fmt.Errorf("device_seq_checkpoint upsert: %w", err)
	}
	return nil
}

// Compile-time assertion: Repository satisfies the domain interface.
var _ devicecheckpoint.Repository = (*Repository)(nil)
