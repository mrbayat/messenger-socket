// Package cassandra is the gateway's Cassandra infrastructure
// adapter. It produces a tuned gocql ClusterConfig + Session
// without defining any schema, table, repository, or query (other
// than a connectivity-only health-check against system.local).
//
// Mirrors the project's existing infrastructure-adapter shape:
//
//   - New(ctx, cfg) (*Client, func(), error) — constructor returns
//     a cleanup callable that Wire chains into the partial-init
//     rollback. Same convention as cache/redis.New.
//   - HealthCheck(ctx) error — method called by the app's
//     healthCheckAll loop at startup. Same convention.
//   - Close() error — called by the app's shutdown coordinator.
//
// The adapter does NOT log internally — errors are surfaced via
// return values and handled at the boundary. The project's main.go
// startup banner + stderr fallbacks provide the connect/shutdown
// signal. Sensitive fields (username, password, TLS key paths)
// flow through gocql's authenticator/SslOptions only — never into
// any string formatter.
package cassandra

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"os"
	"strings"

	"github.com/gocql/gocql"
	"github.com/matfagroup/otelkit/cassandrakit"

	"socket-gateway-service/internal/infrastructure/config"
)

// BuildCluster constructs a *gocql.ClusterConfig from the project's
// CassandraConfig. It does NOT establish the session — that's
// NewSession's job. Separation allows the cluster to be inspected
// or tested without dialing.
//
// Routing: token-aware always; additionally DC-aware when cfg.Datacenter
// is set. Auth + TLS are opt-in and validated in CassandraConfig.Validate.
func BuildCluster(cfg config.CassandraConfig) (*gocql.ClusterConfig, error) {
	if len(cfg.Hosts) == 0 {
		return nil, errors.New("cassandra: at least one host is required")
	}
	if cfg.Keyspace == "" {
		return nil, errors.New("cassandra: keyspace is required")
	}

	cluster := gocql.NewCluster(cfg.Hosts...)
	cluster.Port = cfg.Port
	cluster.Keyspace = cfg.Keyspace
	cluster.NumConns = cfg.NumConns
	cluster.ConnectTimeout = cfg.ConnectTimeout
	cluster.Timeout = cfg.Timeout
	cluster.WriteTimeout = cfg.WriteTimeout

	consistency, err := parseConsistency(cfg.Consistency)
	if err != nil {
		return nil, fmt.Errorf("cassandra: invalid consistency: %w", err)
	}
	cluster.Consistency = consistency

	serialConsistency, err := parseSerialConsistency(cfg.SerialConsistency)
	if err != nil {
		return nil, fmt.Errorf("cassandra: invalid serial consistency: %w", err)
	}
	cluster.SerialConsistency = serialConsistency

	// Retry policy — exponential backoff with bounded retries.
	// Applied to ALL queries by default; per-query overrides land
	// in future feature phases if needed.
	cluster.RetryPolicy = &gocql.ExponentialBackoffRetryPolicy{
		NumRetries: cfg.RetryNumRetries,
		Min:        cfg.RetryMinInterval,
		Max:        cfg.RetryMaxInterval,
	}

	// Host selection: token-aware always; DC-aware additionally when
	// a datacenter is configured. Production deployments rely on
	// this for correct cross-DC routing; single-DC dev still
	// benefits from the token-aware optimization.
	if cfg.Datacenter != "" {
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(
			gocql.DCAwareRoundRobinPolicy(cfg.Datacenter),
		)
	} else {
		cluster.PoolConfig.HostSelectionPolicy = gocql.TokenAwareHostPolicy(
			gocql.RoundRobinHostPolicy(),
		)
	}

	// Auth — only when BOTH username and password are set (validated
	// in CassandraConfig.Validate as all-or-nothing).
	if cfg.Username != "" && cfg.Password != "" {
		cluster.Authenticator = gocql.PasswordAuthenticator{
			Username: cfg.Username,
			Password: cfg.Password,
		}
	}

	// TLS — only when enabled. Insecure-skip-verify is honoured but
	// must NEVER be true in production deployments (the validator
	// can't tell dev from prod; operations is responsible for the
	// invariant).
	if cfg.TLSEnabled {
		tlsConfig, err := buildTLSConfig(cfg)
		if err != nil {
			return nil, fmt.Errorf("cassandra: TLS config build: %w", err)
		}
		cluster.SslOpts = &gocql.SslOptions{
			Config:                 tlsConfig,
			EnableHostVerification: !cfg.TLSInsecureSkipVerify,
		}
	}

	cassandrakit.Instrument(cluster)
	return cluster, nil
}

// parseConsistency maps the human-readable string to gocql's enum.
// Case-insensitive; underscores in the wire form match the project's
// env convention.
func parseConsistency(s string) (gocql.Consistency, error) {
	switch strings.ToUpper(s) {
	case "ANY":
		return gocql.Any, nil
	case "ONE":
		return gocql.One, nil
	case "TWO":
		return gocql.Two, nil
	case "THREE":
		return gocql.Three, nil
	case "QUORUM":
		return gocql.Quorum, nil
	case "ALL":
		return gocql.All, nil
	case "LOCAL_QUORUM":
		return gocql.LocalQuorum, nil
	case "EACH_QUORUM":
		return gocql.EachQuorum, nil
	case "LOCAL_ONE":
		return gocql.LocalOne, nil
	default:
		return 0, fmt.Errorf("unknown consistency: %q", s)
	}
}

// parseSerialConsistency covers the two LWT-applicable values.
// Cassandra's serial consistency is a strictly narrower set than
// the regular one — only SERIAL and LOCAL_SERIAL are accepted.
func parseSerialConsistency(s string) (gocql.SerialConsistency, error) {
	switch strings.ToUpper(s) {
	case "SERIAL":
		return gocql.Serial, nil
	case "LOCAL_SERIAL":
		return gocql.LocalSerial, nil
	default:
		return 0, fmt.Errorf("unknown serial consistency: %q (only SERIAL or LOCAL_SERIAL allowed)", s)
	}
}

// buildTLSConfig loads CA + optional client cert/key from disk and
// returns a *tls.Config gocql understands. Insecure-skip-verify is
// honoured but should not be true in production.
//
// CA path is required (validated by CassandraConfig.Validate when
// TLSEnabled). Client cert/key are required together (mutual TLS)
// or both absent (server-auth-only TLS) — also validated.
func buildTLSConfig(cfg config.CassandraConfig) (*tls.Config, error) {
	caBytes, err := os.ReadFile(cfg.TLSCAPath)
	if err != nil {
		return nil, fmt.Errorf("read CA: %w", err)
	}
	caPool := x509.NewCertPool()
	if !caPool.AppendCertsFromPEM(caBytes) {
		return nil, errors.New("CA: no certificates parsed from PEM")
	}

	tlsCfg := &tls.Config{
		RootCAs:            caPool,
		InsecureSkipVerify: cfg.TLSInsecureSkipVerify, //nolint:gosec // ENV-gated; never true in production
		MinVersion:         tls.VersionTLS12,
	}

	if cfg.TLSCertPath != "" && cfg.TLSKeyPath != "" {
		cert, err := tls.LoadX509KeyPair(cfg.TLSCertPath, cfg.TLSKeyPath)
		if err != nil {
			return nil, fmt.Errorf("load client cert/key: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}

	return tlsCfg, nil
}
