// Package repo is the only place that talks to Postgres, and it only reads.
//
// It reads trading's two gateway views — `gateway_accounts` and `gateway_orders`
// — from trading's database. Those names say "gateway" because the gateway was
// the first reader of them; they are trading's views over trading's `accounts`
// and `orders`, and they are the read contract this service is granted. The
// gateway's own database is never opened: reading a second copy of the book would
// mean deciding a liquidation against balances that moved somewhere else.
//
// Nothing is ever written. Every effect this service has is a FORCE_CLOSE on
// fx.orders, which trading executes and records. See docs/adr/fxts_risk/0001.
package repo

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// ReadTimeout bounds one snapshot read. It is generous compared to the query's
// real cost — the whole book in two statements — because a reconcile that stalls
// is a reconcile whose failure the service has to report rather than wait out.
const ReadTimeout = 10 * time.Second

// DB is the Postgres side of the service.
type DB struct {
	pool *pgxpool.Pool
}

// Open connects the pool. It does not ping: the caller pings with retries, so a
// Postgres container still coming up is a retry rather than a crash.
func Open(ctx context.Context, url string, maxConns int) (*DB, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("repo: parse TRADING_DATABASE_URL: %w", err)
	}
	cfg.MaxConns = int32(maxConns)
	cfg.MinConns = 1
	cfg.MaxConnLifetime = 30 * time.Minute
	cfg.MaxConnIdleTime = 5 * time.Minute
	cfg.HealthCheckPeriod = time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("repo: connect: %w", err)
	}
	return &DB{pool: pool}, nil
}

func (d *DB) Close() { d.pool.Close() }

// Ping checks the database is answering.
func (d *DB) Ping(ctx context.Context) error {
	if err := d.pool.Ping(ctx); err != nil {
		return fmt.Errorf("repo: ping: %w", err)
	}
	return nil
}

// CheckViews confirms the role this service connects as can SELECT the two views
// it needs. A missing grant is a configuration mistake that looks like a healthy
// process until the first reconcile, so it is checked before the first one.
//
// information_schema.table_privileges reports what the current user may do;
// checking it is how a wrong role is named as a wrong role instead of surfacing
// as a permission denied halfway through startup.
func (d *DB) CheckViews(ctx context.Context, views []string) error {
	var granted int
	err := d.pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.table_privileges
		WHERE grantee = CURRENT_USER
		  AND table_name = ANY($1)
		  AND privilege_type = 'SELECT'`,
		views,
	).Scan(&granted)
	if err != nil {
		return fmt.Errorf("repo: check grants: %w", err)
	}
	if granted < len(views) {
		return fmt.Errorf("repo: role %s needs SELECT on %s; got %d of %d. Run fxts_trading/scripts/readonly-role.sql",
			"<current user>", viewList(views), granted, len(views))
	}
	return nil
}

func viewList(views []string) string {
	out := make([]string, len(views))
	copy(out, views)
	return fmt.Sprintf("%v", out)
}

// AccountRow is one row of gateway_accounts.
//
// quota is read but never used to decide anything: it is derived state, and a
// Margin Level computed against it would be a ratio of a ratio. It is kept for
// the invariant check on reconcile.
type AccountRow struct {
	AccountID uuid.UUID
	Balance   wire.Money
	Quota     wire.Money
	Status    string
}

// OrderRow is one open position: a row of gateway_orders whose status is OPEN.
// There are no partial closes in this family, so a row is a whole position.
type OrderRow struct {
	OrderID   uuid.UUID
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	Quote     wire.Money
	Margin    wire.Money
}

// Snapshot is the whole book at one instant: every account regardless of status,
// and every open position.
type Snapshot struct {
	Accounts []AccountRow
	Orders   []OrderRow
}

// Snapshot reads both views, with no pagination and no
// per-account queries.
//
// A partial snapshot would mean a risk view that is briefly incomplete, and an
// incomplete view is the torn state a wrong FORCE_CLOSE is decided from. The
// book is bounded by what trading holds, and `orders_account_status` makes the
// open-only read cheap.
//
// Deleted accounts are included. A deleted account still holds margin and still
// has positions trading can close, so leaving it out would mean the one account
// nobody is watching.
//
// No rows is a successful read. `gateway_accounts` is `accounts` with no filter,
// so an empty snapshot means no account exists yet — an empty book, which is a
// state of the book rather than a fault in the read. Deciding what an empty book
// means belongs to the process that owns the decision, not here (docs/adr/fxts_risk/0011).
func (d *DB) Snapshot(ctx context.Context) (Snapshot, error) {
	return d.readSnapshot(ctx, nil)
}

// SnapshotAccounts reads only the requested accounts and their OPEN positions.
// An empty request never touches the database. The predicates are against the
// account key of both views, not a filter applied to a fetched global book.
func (d *DB) SnapshotAccounts(ctx context.Context, ids []uuid.UUID) (Snapshot, error) {
	if len(ids) == 0 {
		return Snapshot{}, nil
	}
	return d.readSnapshot(ctx, ids)
}

func (d *DB) readSnapshot(ctx context.Context, ids []uuid.UUID) (Snapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, ReadTimeout)
	defer cancel()

	var snap Snapshot

	// Both statements must describe the same committed book. A plain read-only
	// transaction would still get a new snapshot for each SELECT.
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly})
	if err != nil {
		return Snapshot{}, fmt.Errorf("repo: begin snapshot: %w", err)
	}
	defer tx.Rollback(ctx)

	// A standby can grant SELECT and return a perfectly consistent book that
	// predates an already-published commit. Check inside this read transaction
	// so pool rotation or failover cannot silently change the source.
	var recovery bool
	if err := tx.QueryRow(ctx, "SELECT pg_catalog.pg_is_in_recovery()").Scan(&recovery); err != nil {
		return Snapshot{}, fmt.Errorf("repo: verify trading primary: %w", err)
	}
	if recovery {
		return Snapshot{}, fmt.Errorf("repo: risk snapshots require the trading primary, not a standby")
	}

	accountSQL := "SELECT account_id, balance, quota, status FROM gateway_accounts"
	orderSQL := `SELECT order_id, account_id, symbol, side, amount, order_quote, margin
		FROM gateway_orders WHERE status = 'OPEN'`
	var args []any
	if ids != nil {
		const filter = "account_id = ANY($1::uuid[])"
		accountSQL += " WHERE " + filter
		orderSQL += " AND " + filter
		args = []any{pguuid.ToSlice(ids)}
	}
	accounts, err := tx.Query(ctx, accountSQL, args...)
	if err != nil {
		return snap, fmt.Errorf("repo: read accounts: %w", err)
	}
	for accounts.Next() {
		var (
			id      pgtype.UUID
			balance pgtype.Numeric
			quota   pgtype.Numeric
			status  string
		)
		if err := accounts.Scan(&id, &balance, &quota, &status); err != nil {
			accounts.Close()
			return snap, fmt.Errorf("repo: scan account: %w", err)
		}
		b, err := wire.FromNumeric(balance)
		if err != nil {
			accounts.Close()
			return snap, fmt.Errorf("repo: account %s balance: %w", idOf(id), err)
		}
		q, err := wire.FromNumeric(quota)
		if err != nil {
			accounts.Close()
			return snap, fmt.Errorf("repo: account %s quota: %w", idOf(id), err)
		}
		snap.Accounts = append(snap.Accounts, AccountRow{
			AccountID: idOf(id), Balance: b, Quota: q, Status: status,
		})
	}
	accounts.Close()
	if err := accounts.Err(); err != nil {
		return snap, fmt.Errorf("repo: read accounts: %w", err)
	}

	orders, err := tx.Query(ctx, orderSQL, args...)
	if err != nil {
		return snap, fmt.Errorf("repo: read orders: %w", err)
	}
	for orders.Next() {
		var (
			orderID   pgtype.UUID
			accountID pgtype.UUID
			symbol    string
			side      string
			amount    int64
			quote     pgtype.Numeric
			margin    pgtype.Numeric
		)
		if err := orders.Scan(&orderID, &accountID, &symbol, &side, &amount, &quote, &margin); err != nil {
			orders.Close()
			return snap, fmt.Errorf("repo: scan order: %w", err)
		}
		q, err := wire.FromNumeric(quote)
		if err != nil {
			orders.Close()
			return snap, fmt.Errorf("repo: order %s quote: %w", idOf(orderID), err)
		}
		m, err := wire.FromNumeric(margin)
		if err != nil {
			orders.Close()
			return snap, fmt.Errorf("repo: order %s margin: %w", idOf(orderID), err)
		}
		snap.Orders = append(snap.Orders, OrderRow{
			OrderID: idOf(orderID), AccountID: idOf(accountID),
			Symbol: symbol, Side: side, Amount: amount, Quote: q, Margin: m,
		})
	}
	orders.Close()
	if err := orders.Err(); err != nil {
		return snap, fmt.Errorf("repo: read orders: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return Snapshot{}, fmt.Errorf("repo: finish snapshot: %w", err)
	}
	return snap, nil
}

// idOf reads an id back. Every id column selected here is NOT NULL, so a NULL is
// a view that contradicts its own schema, which pguuid says loudly rather than
// turning into the zero id of an account nobody owns.
func idOf(v pgtype.UUID) uuid.UUID { return pguuid.MustFrom(v) }
