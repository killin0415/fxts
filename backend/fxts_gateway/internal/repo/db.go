// Package repo is the Postgres persistence layer. It speaks rows and errors, never
// HTTP or business rules. It owns two pools: this service's own database, and a
// read-only one on fxts_trading's.
package repo

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

// schemaSQL is the DDL applied at startup. It is idempotent, so restarting
// against an existing database is a no-op.
//
//go:embed schema.sql
var schemaSQL string

// DB holds the connection pool shared by every store.
type DB struct {
	Pool *pgxpool.Pool
}

// Open connects the pool and proves the database is reachable before serving.
func Open(ctx context.Context, dsn string, maxConns int) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("repo: invalid DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("repo: cannot connect to the database: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("repo: cannot reach the database: %w", err)
	}
	return &DB{Pool: pool}, nil
}

// ApplySchema runs the embedded DDL.
func (d *DB) ApplySchema(ctx context.Context) error {
	if _, err := d.Pool.Exec(ctx, schemaSQL); err != nil {
		return fmt.Errorf("repo: cannot apply schema.sql: %w", err)
	}
	return nil
}

func (d *DB) Close() {
	d.Pool.Close()
}

// PoolStats reports the connections this pool has handed out and the ceiling on it,
// which is what /metrics publishes for both pools. A pool that is at its ceiling is
// a request that is waiting rather than a request that is slow, and nothing else in
// these logs says which.
func (d *DB) PoolStats() (inUse, maxConns int32) {
	s := d.Pool.Stat()
	return s.AcquiredConns(), s.MaxConns()
}

// gatewayViews are the views fxts_trading publishes for this service to read, and
// the only objects the read-only role can see. Naming them here is what lets a
// misconfigured deployment fail at startup instead of on a user's first request:
// applying fxts_trading's schema is a step outside this repository, so it is the
// kind of thing that gets forgotten. See docs/adr/fxts_gateway/0002.
var gatewayViews = []string{"gateway_accounts", "gateway_orders", "gateway_closes"}

// TradingDB is the second pool: fxts_trading's database, read through those views
// as a role that has SELECT on nothing else. This service never writes here — the
// role it connects as could not, even if the code tried.
type TradingDB struct {
	Pool *pgxpool.Pool
}

// OpenTrading connects the read-only pool and proves the database is reachable.
func OpenTrading(ctx context.Context, dsn string, maxConns int) (*TradingDB, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("repo: invalid TRADING_DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("repo: cannot connect to fxts_trading's database: %w", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("repo: cannot reach fxts_trading's database: %w", err)
	}
	return &TradingDB{Pool: pool}, nil
}

// PoolStats is DB.PoolStats for the read-only pool. It is the one worth watching:
// the role fxts_trading grants has its own ceiling of 20 connections
// (backend/fxts_trading/scripts/readonly-role.sql), so this pool can be refused by
// the database at a number below TRADING_DB_MAX_CONNS, and the only sign of that is
// a request waiting.
func (t *TradingDB) PoolStats() (inUse, maxConns int32) {
	s := t.Pool.Stat()
	return s.AcquiredConns(), s.MaxConns()
}

// RequireViews reports which published views are missing. A base table is not
// accepted: a table named gateway_accounts would mean someone copied the shape
// rather than publishing it, and the copy drifts from the real thing in silence.
func (t *TradingDB) RequireViews(ctx context.Context) error {
	rows, err := t.Pool.Query(ctx,
		`SELECT c.relname FROM pg_catalog.pg_class c
		 JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
		 WHERE n.nspname = 'public' AND c.relname = ANY($1) AND c.relkind IN ('v', 'm')`,
		gatewayViews)
	if err != nil {
		return fmt.Errorf("repo: cannot inspect fxts_trading's schema: %w", err)
	}
	defer rows.Close()

	found := map[string]bool{}
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return fmt.Errorf("repo: cannot read fxts_trading's schema: %w", err)
		}
		found[name] = true
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("repo: cannot read fxts_trading's schema: %w", err)
	}

	var missing []string
	for _, name := range gatewayViews {
		if !found[name] {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("repo: fxts_trading's database has no view %s; start fxts_trading once and "+
			"run backend/fxts_trading/scripts/readonly-role.sql", strings.Join(missing, ", "))
	}
	return nil
}

func (t *TradingDB) Close() {
	t.Pool.Close()
}

// ErrNoUser is returned when a row lookup or update finds nothing.
var ErrNoUser = errors.New("repo: no such user")

// Duplicate-key errors, named by the constraint in schema.sql.
var (
	ErrDuplicateUsername = errors.New("repo: username already taken")
	ErrDuplicateEmail    = errors.New("repo: email already taken")
	ErrAliasTaken        = errors.New("repo: alias already taken for this user")
)

// ErrAccountBound says an account id is already bound to someone. It is a
// double-provisioning attempt, not a user error: cmd/accountctl refuses it before
// it publishes anything.
var ErrAccountBound = errors.New("repo: account is already bound")

// ErrNoOrder says an order id is not in gateway_orders at all.
var ErrNoOrder = errors.New("repo: no such order")

// ErrNoBinding says an account id is not bound to the user being asked about. It
// is deliberately indistinguishable from "no such account": a caller cannot learn
// which account ids exist by probing for someone else's.
var ErrNoBinding = errors.New("repo: account is not bound to this user")

// ErrUserHasAccounts is the FK guard on account_bindings: deleting a user whose
// accounts still exist is refused, not cascaded.
var ErrUserHasAccounts = errors.New("repo: user still has bound accounts")

var ErrUserSuspended = errors.New("repo: user is suspended")

var ErrCredentialChanged = errors.New("repo: verified credentials no longer current")
