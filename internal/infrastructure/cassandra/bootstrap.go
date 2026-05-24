package cassandra

import (
	"context"
	"fmt"

	"github.com/gocql/gocql"

	"socket-gateway-service/internal/infrastructure/config"
)

// ensureKeyspace opens a keyspace-less session to the configured
// cluster, runs CREATE KEYSPACE IF NOT EXISTS for cfg.Keyspace,
// then closes that bootstrap session. The main session opened by
// New() afterwards binds to the (now-guaranteed-to-exist) keyspace.
//
// CREATE KEYSPACE IF NOT EXISTS is idempotent: if the keyspace
// already exists, the statement is a no-op and the pre-existing
// replication settings are preserved. ReplicationFactor + the
// Datacenter-derived strategy only take effect on fresh creation.
//
// Strategy selection:
//   - cfg.Datacenter == "" → SimpleStrategy with cfg.ReplicationFactor
//   - cfg.Datacenter != "" → NetworkTopologyStrategy with
//     {<datacenter>: cfg.ReplicationFactor}
//
// SAFETY: cfg.Keyspace is validated by CassandraConfig.Validate
// against keyspaceNamePattern (alphanum + underscore, not starting
// with a digit), so splicing it into the CQL string here is safe.
// Datacenter has no similar runtime validator — Cassandra rejects
// malformed DC names at the server side, surfacing as a clear
// error from the CQL statement; that's the right boundary.
func ensureKeyspace(ctx context.Context, cfg config.CassandraConfig) error {
	bootstrapCluster, err := buildBootstrapCluster(cfg)
	if err != nil {
		return err
	}

	session, err := bootstrapCluster.CreateSession()
	if err != nil {
		return fmt.Errorf("cassandra: bootstrap session: %w", err)
	}
	defer session.Close()

	stmt := fmt.Sprintf(
		"CREATE KEYSPACE IF NOT EXISTS %s WITH replication = %s",
		cfg.Keyspace,
		replicationCQL(cfg),
	)

	if err := session.Query(stmt).WithContext(ctx).Exec(); err != nil {
		return fmt.Errorf("cassandra: ensure keyspace %q: %w", cfg.Keyspace, err)
	}
	return nil
}

// buildBootstrapCluster is BuildCluster minus the keyspace binding.
// We can't reuse BuildCluster directly because CreateSession against
// a non-existent keyspace fails — the bootstrap step exists
// precisely to dial without that constraint.
//
// Every other connection-level setting (auth, TLS, timeouts,
// retries, host policy) is preserved so the bootstrap session
// behaves identically to the main session in every other respect.
func buildBootstrapCluster(cfg config.CassandraConfig) (*gocql.ClusterConfig, error) {
	noKeyspace := cfg
	noKeyspace.Keyspace = "placeholder" // satisfy BuildCluster's required-field check
	cluster, err := BuildCluster(noKeyspace)
	if err != nil {
		return nil, err
	}
	cluster.Keyspace = "" // dial without a keyspace bound
	return cluster, nil
}

// replicationCQL renders the WITH replication = {...} fragment for
// CREATE KEYSPACE. Quoted single-quotes around map keys/values
// match Cassandra's CQL syntax.
func replicationCQL(cfg config.CassandraConfig) string {
	if cfg.Datacenter == "" {
		return fmt.Sprintf(
			"{'class': 'SimpleStrategy', 'replication_factor': %d}",
			cfg.ReplicationFactor,
		)
	}
	return fmt.Sprintf(
		"{'class': 'NetworkTopologyStrategy', '%s': %d}",
		cfg.Datacenter,
		cfg.ReplicationFactor,
	)
}
