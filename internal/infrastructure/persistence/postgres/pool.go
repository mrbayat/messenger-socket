package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/matfa/api-gateway-websocket/internal/infrastructure/config"
)

// Pool is a thin wrapper around *pgxpool.Pool that satisfies the application's
// Database port and exposes the underlying pool to repository implementations
// added in later phases.
type Pool struct {
	pool *pgxpool.Pool
}

// New constructs a tuned pgxpool from cfg and pings the database before
// returning so callers fail fast on misconfiguration or unreachable hosts.
// The returned cleanup closes the pool — Wire chains it when a later
// provider fails so we don't leak this connection.
func New(ctx context.Context, cfg config.PostgresConfig) (*Pool, func(), error) {
	pgxCfg, err := pgxpool.ParseConfig(cfg.DSN())
	if err != nil {
		return nil, nil, fmt.Errorf("postgres: parse dsn: %w", err)
	}

	pgxCfg.MaxConns = cfg.MaxConns
	pgxCfg.MinConns = cfg.MinConns
	pgxCfg.MaxConnLifetime = cfg.MaxConnLifetime
	pgxCfg.MaxConnIdleTime = cfg.MaxConnIdleTime

	pool, err := pgxpool.NewWithConfig(ctx, pgxCfg)
	if err != nil {
		return nil, nil, fmt.Errorf("postgres: new pool: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, nil, fmt.Errorf("postgres: ping: %w", err)
	}

	p := &Pool{pool: pool}
	return p, p.Close, nil
}

// HealthCheck pings the database, honouring ctx for cancellation.
func (p *Pool) HealthCheck(ctx context.Context) error {
	if p.pool == nil {
		return ErrPoolClosed
	}
	return p.pool.Ping(ctx)
}

// Close drains the pool. Safe to call multiple times.
func (p *Pool) Close() {
	if p.pool == nil {
		return
	}
	p.pool.Close()
	p.pool = nil
}

// Pool exposes the raw pgxpool for repositories added in later phases. It
// returns nil after Close.
func (p *Pool) Pool() *pgxpool.Pool {
	return p.pool
}
