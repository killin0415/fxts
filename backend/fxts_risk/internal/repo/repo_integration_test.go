//go:build integration

package repo

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/env"
	"github.com/kurotail/fxts/backend/fxts_common/itest"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"github.com/stretchr/testify/require"
)

// These tests need a real PostgreSQL, because the thing they assert is what
// PostgreSQL grants: which views this role may read, and that it may not reach
// anything else. A fake answers whatever the code asks it, so it can never notice a
// grant that is too wide.
//
// They run against the dev stack, as the role this service actually connects as:
//
//	podman compose up -d postgres                       # in backend/fxts_trading
//	psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' \
//	  -f backend/fxts_trading/scripts/readonly-role.sql
//	INTEGRATION=1 go test -tags integration ./internal/repo -race
//
// The dev stack's DSN for this service's own read-only role. itest carries the broker
// endpoints but not this one: no other service's tests read trading's database as
// fxts_risk, so the name belongs here.
const defaultTestDatabaseURL = "postgres://fxts_risk:fxts_risk@127.0.0.1:5433/fxts_trading?sslmode=disable"

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	itest.Require(t)
	return env.String("TEST_DATABASE_URL", defaultTestDatabaseURL)
}

// Optional real hot standby: it may have all the expected rows and SELECT
// grants and still be behind the commit that produced an incoming trade.
func TestRecoveryServerIsNotAnAuthoritativeBook(t *testing.T) {
	itest.Require(t)
	url := os.Getenv("TEST_RISK_STANDBY_URL")
	if url == "" {
		t.Skip("set TEST_RISK_STANDBY_URL to a disposable PostgreSQL hot standby")
	}
	db, err := Open(t.Context(), url, 1)
	require.NoError(t, err)
	defer db.Close()
	var recovery bool
	require.NoError(t, db.pool.QueryRow(t.Context(), "SELECT pg_catalog.pg_is_in_recovery()").Scan(&recovery))
	require.True(t, recovery, "the fixture must actually be a standby")
	_, err = db.Snapshot(t.Context())
	require.ErrorContains(t, err, "primary")
	_, err = db.SnapshotAccounts(t.Context(), []uuid.UUID{uuid.New()})
	require.ErrorContains(t, err, "primary")
}

// defaultTestOwnerURL is trading's own role. The read role cannot build the state one
// test needs — a book with no accounts in it — so that schema is made by whoever can
// write, and dropped again.
const defaultTestOwnerURL = "postgres://fxts:fxts@127.0.0.1:5433/fxts_trading"

func testOwnerURL(t *testing.T) string {
	t.Helper()
	itest.Require(t)
	return env.String("TEST_DATABASE_OWNER_URL", defaultTestOwnerURL)
}

func openTestDB(t *testing.T) *DB {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	db, err := Open(ctx, testDatabaseURL(t), 2)
	require.NoError(t, err)
	t.Cleanup(db.Close)

	require.NoError(t, db.Ping(ctx))
	return db
}

// The two views are the whole read contract, so the grant is checked by asking the
// database what this role can SELECT rather than by trying to read and hoping.
// gateway_closes is the view trading hands to the gateway and not to this service:
// a close's post-state arrives on fx.trades, and reading closes would be a second
// path to the same fact.
func TestTheRoleCanReadTheTwoViewsAndNothingElse(t *testing.T) {
	db := openTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	require.NoError(t, db.CheckViews(ctx, []string{"gateway_accounts", "gateway_orders"}))

	err := db.CheckViews(ctx, []string{"gateway_accounts", "gateway_orders", "gateway_closes"})
	require.Error(t, err, "SELECT on gateway_closes would be a grant wider than the contract")
	require.Contains(t, err.Error(), "gateway_closes")

	rows, err := db.pool.Query(ctx, `
		SELECT DISTINCT table_name FROM information_schema.table_privileges
		WHERE grantee = CURRENT_USER AND privilege_type = 'SELECT' AND table_schema = 'public'
		ORDER BY table_name`)
	require.NoError(t, err)
	defer rows.Close()

	var names []string
	for rows.Next() {
		var name string
		require.NoError(t, rows.Scan(&name))
		names = append(names, name)
	}
	require.NoError(t, rows.Err())

	require.Equal(t, []string{"gateway_accounts", "gateway_orders"}, names,
		"the role reaches exactly the two views: no base tables, no closes, no writes")
}

// A snapshot is the whole book in two statements, and the shape the engine decides
// from has to hold against the real rows: every position belongs to an account the
// snapshot also returned, only OPEN orders appear, and quota still equals balance
// minus the margin locked by those orders.
func TestSnapshotMatchesTheViews(t *testing.T) {
	db := openTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	snap, err := db.Snapshot(ctx)
	require.NoError(t, err)

	byAccount := make(map[uuid.UUID]AccountRow, len(snap.Accounts))
	for _, a := range snap.Accounts {
		require.NotEqual(t, uuid.Nil(), a.AccountID, "an account row with no id is not an account")
		require.NotContains(t, []string{"PENDING", "PROVISIONING"}, a.Status,
			"the view is only what a caller can act on")
		byAccount[a.AccountID] = a
	}

	margin := map[uuid.UUID]wire.Money{}
	for _, o := range snap.Orders {
		_, ok := byAccount[o.AccountID]
		require.True(t, ok, "order %s belongs to account %s, which the snapshot did not return",
			o.OrderID, o.AccountID)

		require.Contains(t, []string{"BUY", "SELL"}, o.Side, "a side the evaluator cannot price")
		require.Positive(t, o.Amount, "a zero-amount position is not a position")
		require.True(t, o.Quote.IsPositive(), "a position priced at zero would be priced at nothing")
		require.False(t, o.Margin.IsNegative(), "margin locked out of the balance cannot be negative")

		margin[o.AccountID] = margin[o.AccountID].Add(o.Margin)
	}

	for id, a := range byAccount {
		expected := a.Balance.Sub(margin[id])
		require.True(t, expected.Equal(a.Quota),
			"account %s: quota %s is not balance %s minus margin %s — trading's derived column disagrees with its rows",
			id, wire.Text(a.Quota), wire.Text(a.Balance), wire.Text(margin[id]))
	}
}

// An empty book is a read that succeeded, not a failure. `gateway_accounts` is
// `accounts` with no filter, so no rows means no account exists yet — and reading that
// as an error would make every reconcile report a database that is answering normally
// (docs/adr/fxts_risk/0011).
//
// The dev stack's own accounts are not touched. The owner role builds a throwaway
// schema holding the same two view names over empty base tables, gives the read role
// its grants there, and the snapshot runs through a pool whose search_path resolves
// those names first. Same role, same queries, only an empty book.
func TestEmptyBookReadsAsEmptyAndNotFailed(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	owner, err := pgxpool.New(ctx, testOwnerURL(t))
	require.NoError(t, err)

	const schema = "empty_book_test"
	for _, stmt := range []string{
		"DROP SCHEMA IF EXISTS " + schema + " CASCADE",
		"CREATE SCHEMA " + schema,
		`CREATE TABLE ` + schema + `.accounts (
			account_id uuid, balance numeric(38,10), quota numeric(38,10),
			status text, created_at bigint, updated_at bigint)`,
		`CREATE TABLE ` + schema + `.orders (
			order_id uuid, account_id uuid, symbol text, side text, amount bigint,
			order_quote numeric(38,10), margin numeric(38,10),
			status text, created_at bigint, updated_at bigint)`,
		// The bodies name the empty tables explicitly. A view written as `FROM accounts`
		// would be resolved against the owner's search_path and bind to the dev stack's
		// real rows, which is the opposite of the book being read here.
		`CREATE VIEW ` + schema + `.gateway_accounts AS
			SELECT account_id, balance, quota, status, created_at, updated_at
			FROM ` + schema + `.accounts`,
		`CREATE VIEW ` + schema + `.gateway_orders AS
			SELECT order_id, account_id, symbol, side, amount, order_quote, margin, status,
			       created_at, updated_at
			FROM ` + schema + `.orders`,
		"GRANT USAGE ON SCHEMA " + schema + " TO fxts_risk",
		"GRANT SELECT ON " + schema + ".gateway_accounts, " + schema + ".gateway_orders TO fxts_risk",
	} {
		_, err := owner.Exec(ctx, stmt)
		require.NoError(t, err, stmt)
	}

	t.Cleanup(func() {
		_, err := owner.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
		owner.Close()
		require.NoError(t, err, "the throwaway schema outlived the test")
	})

	url := testDatabaseURL(t)
	if strings.Contains(url, "?") {
		url += "&"
	} else {
		url += "?"
	}
	url += "search_path=" + schema + ",public"

	db, err := Open(ctx, url, 2)
	require.NoError(t, err)
	defer db.Close()
	require.NoError(t, db.Ping(ctx))

	snap, err := db.Snapshot(ctx)
	require.NoError(t, err, "an empty book is an empty snapshot, not a failed read")
	require.Empty(t, snap.Accounts)
	require.Empty(t, snap.Orders)
}

// The view is a read, not a write path: this service's effect on the world is a
// FORCE_CLOSE on fx.orders, and trading executes it. Anything this role can write
// would be a decision made outside that contract.
//
// The check is the privilege list rather than a try-and-see, because a write can be
// refused for a reason that is not the grant: a view refuses an INSERT as
// "not updatable" before the grant matters at all. Asking which privileges exist
// answers the question that is actually being asked.
func TestTheRoleHoldsNoWritePrivilegeAnywhere(t *testing.T) {
	db := openTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	rows, err := db.pool.Query(ctx, `
		SELECT table_name, privilege_type FROM information_schema.table_privileges
		WHERE grantee = CURRENT_USER AND table_schema = 'public'
		  AND privilege_type <> 'SELECT'
		ORDER BY table_name, privilege_type`)
	require.NoError(t, err)
	defer rows.Close()

	var held []string
	for rows.Next() {
		var table, privilege string
		require.NoError(t, rows.Scan(&table, &privilege))
		held = append(held, table+" "+privilege)
	}
	require.NoError(t, rows.Err())

	require.Empty(t, held,
		"this role holds INSERT/UPDATE/DELETE/TRUNCATE somewhere: %v — every effect belongs on fx.orders", held)

	// Belt and braces: a write attempt is refused, whatever the reason it names.
	for _, stmt := range []string{
		"UPDATE gateway_accounts SET balance = 0",
		"DELETE FROM gateway_orders",
	} {
		_, err := db.pool.Exec(ctx, stmt)
		require.Error(t, err, "%q must not be possible for this role", stmt)
	}
}

// The gateway's own database is never opened: reading a second copy of the book
// would mean deciding a liquidation against balances that moved somewhere else.
// Nothing in this package holds a second DSN, and the pool it builds is the only
// place a DSN can reach, so this checks the one configuration that exists.
func TestOnlyOneDatabaseIsReached(t *testing.T) {
	db := openTestDB(t)

	cfg := db.pool.Config()
	require.NotNil(t, cfg.ConnConfig, "one pool, built from one URL: a second pool would be a second database")
	want, err := pgxpool.ParseConfig(testDatabaseURL(t))
	require.NoError(t, err)
	require.Equal(t, want.ConnConfig.Database, cfg.ConnConfig.Database,
		"the only selected database is the configured trading database")
	require.Equal(t, int32(2), cfg.MaxConns, "the pool ceiling is the one the caller asked for")
}

// betweenReads commits the writer's change immediately before the order query;
// both the old and new book are coherent, but mixing them is not.
type betweenReads struct{ beforeOrders func(context.Context) }

func (b betweenReads) TraceQueryStart(ctx context.Context, _ *pgx.Conn, data pgx.TraceQueryStartData) context.Context {
	if strings.Contains(data.SQL, "FROM gateway_orders") {
		b.beforeOrders(ctx)
	}
	return ctx
}
func (betweenReads) TraceQueryEnd(context.Context, *pgx.Conn, pgx.TraceQueryEndData) {}

func TestSnapshotCannotMixSidesOfACommit(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	owner, err := pgxpool.New(ctx, testOwnerURL(t))
	require.NoError(t, err)
	defer owner.Close()
	schema := "risk_snapshot_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	_, err = owner.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	defer func() {
		_, err := owner.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
	}()
	for _, sql := range []string{
		"CREATE TABLE " + schema + ".book (is_open boolean)",
		"INSERT INTO " + schema + ".book VALUES (true)",
		"CREATE VIEW " + schema + ".gateway_accounts AS SELECT '019e0000-0000-7000-8000-00000000000a'::uuid account_id, (CASE WHEN is_open THEN 100 ELSE 200 END)::numeric balance, 0::numeric quota, 'ACTIVE'::text status FROM " + schema + ".book",
		"CREATE VIEW " + schema + ".gateway_orders AS SELECT '019e0000-0000-7000-8000-000000000001'::uuid order_id, '019e0000-0000-7000-8000-00000000000a'::uuid account_id, 'EURUSD'::text symbol, 'BUY'::text side, 100::bigint amount, 1::numeric order_quote, 100::numeric margin, 'OPEN'::text status FROM " + schema + ".book WHERE is_open",
		"GRANT USAGE ON SCHEMA " + schema + " TO fxts_risk",
		"GRANT SELECT ON ALL TABLES IN SCHEMA " + schema + " TO fxts_risk",
	} {
		_, err = owner.Exec(ctx, sql)
		require.NoError(t, err)
	}
	cfg, err := pgxpool.ParseConfig(testDatabaseURL(t))
	require.NoError(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	committed := false
	cfg.ConnConfig.Tracer = betweenReads{func(ctx context.Context) {
		_, err := owner.Exec(ctx, "UPDATE "+schema+".book SET is_open=false")
		require.NoError(t, err)
		committed = true
	}}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	snap, err := (&DB{pool: pool}).Snapshot(ctx)
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, snap.Accounts, 1)
	require.Equal(t, "100", snap.Accounts[0].Balance.String())
	require.Len(t, snap.Orders, 1, "an account read before the close must still include the pre-close position")
}

func TestScopedSnapshotFiltersBothViewsAtTheSameInstant(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	owner, err := pgxpool.New(ctx, testOwnerURL(t))
	require.NoError(t, err)
	defer owner.Close()
	schema := "risk_scope_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "")
	_, err = owner.Exec(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	defer func() {
		_, err := owner.Exec(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
		require.NoError(t, err)
	}()
	a, b := uuid.NewV7(), uuid.NewV7()
	o1, o2 := uuid.NewV7(), uuid.NewV7()
	for _, q := range []string{
		"CREATE TABLE " + schema + ".book (account_id uuid PRIMARY KEY, order_id uuid NOT NULL, balance numeric NOT NULL, open boolean NOT NULL)",
		"CREATE VIEW " + schema + ".gateway_accounts AS SELECT account_id,balance,balance-10 AS quota,'ACTIVE' AS status FROM " + schema + ".book",
		"CREATE VIEW " + schema + ".gateway_orders AS SELECT order_id,account_id,'EURUSD' AS symbol,'BUY' AS side,100::bigint AS amount,1::numeric AS order_quote,10::numeric AS margin, CASE WHEN open THEN 'OPEN' ELSE 'CLOSED' END AS status FROM " + schema + ".book",
		"GRANT USAGE ON SCHEMA " + schema + " TO fxts_risk",
		"GRANT SELECT ON " + schema + ".gateway_accounts," + schema + ".gateway_orders TO fxts_risk",
	} {
		_, err := owner.Exec(ctx, q)
		require.NoError(t, err)
	}
	_, err = owner.Exec(ctx, "INSERT INTO "+schema+".book VALUES ($1,$2,100,true),($3,$4,900,true)", a.String(), o1.String(), b.String(), o2.String())
	require.NoError(t, err)
	cfg, err := pgxpool.ParseConfig(testDatabaseURL(t))
	require.NoError(t, err)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	changed := false
	cfg.ConnConfig.Tracer = betweenReads{func(ctx context.Context) {
		_, err := owner.Exec(ctx, "UPDATE "+schema+".book SET open=false,balance=200 WHERE account_id=$1", a.String())
		require.NoError(t, err)
		changed = true
	}}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	require.NoError(t, err)
	defer pool.Close()
	db := &DB{pool: pool}
	snap, err := db.SnapshotAccounts(ctx, []uuid.UUID{a, a, uuid.NewV7()})
	require.NoError(t, err)
	require.True(t, changed)
	require.Len(t, snap.Accounts, 1)
	require.Equal(t, a, snap.Accounts[0].AccountID)
	require.Equal(t, "100", snap.Accounts[0].Balance.String())
	require.Len(t, snap.Orders, 1, "scoped orders must exclude B but still see A before its concurrent close")
	require.Equal(t, o1, snap.Orders[0].OrderID)
	snap, err = db.SnapshotAccounts(ctx, []uuid.UUID{a, b})
	require.NoError(t, err)
	require.Len(t, snap.Accounts, 2)
	require.Len(t, snap.Orders, 1)
	require.Equal(t, o2, snap.Orders[0].OrderID)
}
