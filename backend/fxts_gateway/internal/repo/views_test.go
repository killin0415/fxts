package repo

import (
	"context"
	"errors"
	"fxts_gateway/internal/model"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/itest"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// These tests drive the two databases at once: account_bindings in this service's
// Postgres, and the gateway_* views in fxts_trading's. Neither half can be
// convincing with a fake, because the things worth checking are the alias index,
// the foreign keys, and what a read-only role is actually allowed to see.
//
// They skip unless INTEGRATION=1 and all three DSNs are set:
//
//	DATABASE_URL                  this service's database
//	TRADING_DATABASE_URL          fxts_trading, as the read-only fxts_gateway role
//	TRADING_DATABASE_URL_ADMIN    fxts_trading, as its owner, to seed rows
//
// The third one exists only so a test can put an account and an order into
// trading's tables: this service has no way to write there by design, so the
// seeding has to come from the other side's credentials.

type pair struct {
	db    *DB
	trade *TradingDB
	seed  *pgxpool.Pool // trading's owner: seeding only, never a request path
}

// connectPair is the gate every test in this file goes through: itest.Require
// first, then the three DSNs, because a test that reached for a database nobody
// configured fails with a connection error instead of saying what was missing.
func connectPair(ctx context.Context, t *testing.T) pair {
	t.Helper()
	itest.Require(t)

	var missing []string
	for _, name := range []string{"DATABASE_URL", "TRADING_DATABASE_URL", "TRADING_DATABASE_URL_ADMIN"} {
		if os.Getenv(name) == "" {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		t.Skip("not set: ", strings.Join(missing, ", "))
	}

	db, err := Open(ctx, os.Getenv("DATABASE_URL"), 2)
	if err != nil {
		t.Fatalf("Open (gateway): %v", err)
	}
	if err := db.ApplySchema(ctx); err != nil {
		db.Close()
		t.Fatalf("ApplySchema: %v", err)
	}

	trade, err := OpenTrading(ctx, os.Getenv("TRADING_DATABASE_URL"), 2)
	if err != nil {
		db.Close()
		t.Fatalf("OpenTrading: %v", err)
	}
	// The same check cmd/server does at startup: trading's schema is applied
	// outside this repository, so a database that never ran trading is a
	// configuration error rather than an empty result.
	if err := trade.RequireViews(ctx); err != nil {
		trade.Close()
		db.Close()
		t.Fatalf("RequireViews: %v", err)
	}

	seed, err := pgxpool.New(ctx, os.Getenv("TRADING_DATABASE_URL_ADMIN"))
	if err != nil {
		trade.Close()
		db.Close()
		t.Fatalf("seed pool: %v", err)
	}

	p := pair{db: db, trade: trade, seed: seed}
	t.Cleanup(p.close)
	return p
}

func (p pair) close() {
	p.seed.Close()
	p.trade.Close()
	p.db.Close()
}

// TestAccountBindings covers the ownership table the HTTP API depends on: the
// alias rule, the foreign key onto users, and the fact that a lookup by account
// id alone cannot tell a stranger's account from a nonexistent one.
func TestAccountBindings(t *testing.T) {
	ctx := context.Background()
	p := connectPair(ctx, t)

	users := NewUsers(p.db)
	bindings := NewBindings(p.db)

	suffix := uuid.New().String()[:8]
	owner, err := users.Create(ctx, uuid.New(), "bind-"+suffix, "bind-"+suffix+"@example.com", "hash", model.RoleUser)
	if err != nil {
		t.Fatalf("Create user: %v", err)
	}
	stranger, err := users.Create(ctx, uuid.New(), "stranger-"+suffix, "stranger-"+suffix+"@example.com", "hash", model.RoleUser)
	if err != nil {
		t.Fatalf("Create second user: %v", err)
	}

	first, err := bindings.Bind(ctx, uuid.New(), owner.ID, "Main Desk")
	if err != nil {
		t.Fatalf("Bind: %v", err)
	}
	if first.AccountID == uuid.Nil() || first.UserID != owner.ID || first.Alias != "Main Desk" {
		t.Errorf("Bind returned %+v", first)
	}
	if first.CreatedAt.IsZero() || first.UpdatedAt.IsZero() {
		t.Errorf("timestamps not returned: %+v", first)
	}

	// A second account for the same user is normal; a second name the user has
	// already used is not, whichever way the case falls.
	second, err := bindings.Bind(ctx, uuid.New(), owner.ID, "Desk Two")
	if err != nil {
		t.Fatalf("Bind a second account: %v", err)
	}
	if _, err := bindings.Bind(ctx, uuid.New(), owner.ID, "MAIN DESK"); !errors.Is(err, ErrAliasTaken) {
		t.Errorf("reused alias across case = %v, want ErrAliasTaken", err)
	}
	if _, err := bindings.Bind(ctx, uuid.New(), stranger.ID, "Main Desk"); err != nil {
		t.Errorf("another user with the same alias = %v, want success: uniqueness is per user", err)
	}

	t.Cleanup(func() {
		_, _ = p.db.Pool.Exec(ctx, `DELETE FROM account_bindings WHERE user_id = ANY($1)`,
			pguuid.ToSlice([]uuid.UUID{owner.ID, stranger.ID}))
		_, _ = p.db.Pool.Exec(ctx, `DELETE FROM users WHERE id = ANY($1)`,
			pguuid.ToSlice([]uuid.UUID{owner.ID, stranger.ID}))
	})

	if _, err := bindings.Bind(ctx, first.AccountID, stranger.ID, "Stolen id"); !errors.Is(err, ErrAccountBound) {
		t.Errorf("binding an account id that is already bound = %v, want ErrAccountBound", err)
	}
	if _, err := bindings.Bind(ctx, uuid.New(), uuid.New(), "No such user"); !errors.Is(err, ErrNoUser) {
		t.Errorf("binding to a user with no row = %v, want ErrNoUser", err)
	}

	if _, err := p.db.Pool.Exec(ctx, `UPDATE users SET status='suspended' WHERE id=$1`, pguuid.To(owner.ID)); err != nil {
		t.Fatal(err)
	}
	if _, err := bindings.Rename(ctx, first.AccountID, owner.ID, "not written"); !errors.Is(err, ErrUserSuspended) {
		t.Fatalf("suspended alias mutation = %v", err)
	}
	unchanged, err := bindings.Get(ctx, first.AccountID, owner.ID)
	if err != nil || unchanged.Alias != first.Alias {
		t.Fatal("suspended rename modified the alias")
	}
	if _, err := p.db.Pool.Exec(ctx, `UPDATE users SET status='active' WHERE id=$1`, pguuid.To(owner.ID)); err != nil {
		t.Fatal(err)
	}

	got, err := bindings.Get(ctx, first.AccountID, owner.ID)
	if err != nil || got.AccountID != first.AccountID {
		t.Errorf("Get = %+v %v, want the bound row", got, err)
	}
	// Not theirs, and no way to tell that apart from an id that was never minted.
	for _, other := range []uuid.UUID{stranger.ID, uuid.New()} {
		if _, err := bindings.Get(ctx, first.AccountID, other); !errors.Is(err, ErrNoBinding) {
			t.Errorf("Get as %v = %v, want ErrNoBinding", other, err)
		}
		if _, err := bindings.Rename(ctx, first.AccountID, other, "Mine now"); !errors.Is(err, ErrNoBinding) {
			t.Errorf("Rename as %v = %v, want ErrNoBinding", other, err)
		}
	}
	if current, err := bindings.Get(ctx, first.AccountID, owner.ID); err != nil || current.Alias != "Main Desk" {
		t.Errorf("a refused Rename changed the row: %q", current.Alias)
	}

	renamed, err := bindings.Rename(ctx, first.AccountID, owner.ID, "  Renamed  ")
	if err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if renamed.Alias != "  Renamed  " {
		t.Errorf("Rename stored %q: trimming is the service's job, not the database's", renamed.Alias)
	}
	if !renamed.UpdatedAt.After(first.UpdatedAt) {
		t.Errorf("updated_at did not move: %v then %v", first.UpdatedAt, renamed.UpdatedAt)
	}
	// Renaming into a name the user already used is the same refusal, whatever
	// trading thinks about the account's status.
	if _, err := bindings.Rename(ctx, first.AccountID, owner.ID, "desk two"); !errors.Is(err, ErrAliasTaken) {
		t.Errorf("Rename onto a used alias = %v, want ErrAliasTaken", err)
	}

	// Owner answers who owns an account, with the live role and status joined in:
	// what a command says about itself comes from this row, not the caller's token.
	before, err := bindings.Owner(ctx, first.AccountID)
	if err != nil {
		t.Fatalf("Owner: %v", err)
	}
	if before.UserID != owner.ID || before.Alias != "  Renamed  " || before.Role != model.RoleUser || before.Status != model.StatusActive {
		t.Errorf("Owner = %+v", before)
	}
	// Suspension has no endpoint: an operator changes the column, so the test
	// changes it the same way and checks the join notices.
	if _, err := p.db.Pool.Exec(ctx, `UPDATE users SET status = $2 WHERE id = $1`,
		pguuid.To(owner.ID), model.StatusSuspended); err != nil {
		t.Fatalf("suspend: %v", err)
	}
	after, err := bindings.Owner(ctx, first.AccountID)
	if err != nil {
		t.Fatalf("Owner after suspension: %v", err)
	}
	if after.Status != model.StatusSuspended {
		t.Errorf("Owner read a suspended user as %q: a suspended account must not keep sending commands", after.Status)
	}
	if _, err := bindings.Owner(ctx, uuid.New()); !errors.Is(err, ErrNoBinding) {
		t.Errorf("Owner of an unknown id = %v, want ErrNoBinding", err)
	}

	list, err := bindings.ListByUser(ctx, owner.ID)
	if err != nil {
		t.Fatalf("ListByUser: %v", err)
	}
	if len(list) != 2 {
		t.Fatalf("ListByUser returned %d rows, want 2: %+v", len(list), list)
	}
	if list[0].AccountID != second.AccountID {
		t.Errorf("newest first: got %v then %v, want %v first", list[0].AccountID, list[1].AccountID, second.AccountID)
	}
	if list[1].AccountID != first.AccountID {
		t.Errorf("ListByUser returned %+v, want both of the user's accounts", list)
	}

	// A user with accounts cannot be deleted: money state lives in the other
	// database, and a cascade here would orphan it with nothing left to find it by.
	for _, id := range []uuid.UUID{owner.ID, stranger.ID} {
		if err := users.Delete(ctx, id); !errors.Is(err, ErrUserHasAccounts) {
			t.Errorf("Delete a user who owns accounts = %v, want ErrUserHasAccounts", err)
		}
	}
	if _, err := bindings.Get(ctx, first.AccountID, owner.ID); err != nil {
		t.Errorf("the binding disappeared with the refused Delete: %v", err)
	}

	// There is no unbind path yet — docs/fxts_gateway/TODO.md parks it — so this is how the
	// row goes away, and only then does the user become deletable.
	if _, err := p.db.Pool.Exec(ctx, `DELETE FROM account_bindings WHERE user_id = $1`, pguuid.To(stranger.ID)); err != nil {
		t.Fatalf("drop the second user's bindings: %v", err)
	}
	if err := users.Delete(ctx, stranger.ID); err != nil {
		t.Errorf("Delete a user with no accounts = %v, want success", err)
	}
}

// TestGatewayViewReads covers the read-through: what fxts_trading publishes, in
// the shape this service promises on the wire — decimal strings with 10 places,
// bigint nanos, and a close joined onto the order it closed.
func TestGatewayViewReads(t *testing.T) {
	ctx := context.Background()
	p := connectPair(ctx, t)

	reader := NewGatewayReader(p.trade)

	accountID := uuid.New()
	open, closed, foreign := uuid.New(), uuid.New(), uuid.New()
	// Deliberately not increasing with insertion order: newest-first has to be a
	// property of created_at, not of the order rows were written.
	older, newer := time.Now().Add(-time.Hour).UnixNano(), time.Now().UnixNano()

	seedTrading(ctx, t, p.seed, accountID, newer, []seedOrder{
		{
			orderID: closed, created: older, symbol: "EURUSD", margin: "1000.5000000000", status: "CLOSED",
			close: &seedClose{closeID: uuid.New(), quote: "1200.2500000000", change: "200.7500000000", source: "GATEWAY_USER", created: newer},
		},
		{orderID: open, created: newer, symbol: "GBPJPY", margin: "500.0000000000", status: "OPEN"},
	})
	// A second user's account, which must never appear in this service's reads.
	seedTrading(ctx, t, p.seed, foreign, newer, []seedOrder{
		{orderID: uuid.New(), created: newer, symbol: "EURUSD", margin: "9000", status: "OPEN"},
	})
	t.Cleanup(func() {
		for _, id := range []uuid.UUID{accountID, foreign} {
			_, _ = p.seed.Exec(ctx, `DELETE FROM closes WHERE account_id = $1`, pguuid.To(id))
			_, _ = p.seed.Exec(ctx, `DELETE FROM orders WHERE account_id = $1`, pguuid.To(id))
			_, _ = p.seed.Exec(ctx, `DELETE FROM accounts WHERE account_id = $1`, pguuid.To(id))
		}
	})

	states, err := reader.AccountStates(ctx, []uuid.UUID{accountID, foreign, uuid.New()})
	if err != nil {
		t.Fatalf("AccountStates: %v", err)
	}
	got, ok := states[accountID]
	if !ok {
		t.Fatalf("AccountStates did not return the seeded account: %+v", states)
	}
	// numeric(38,10) cast to text keeps the declared scale, which is how the API
	// renders money: exact, 10 fixed decimals, never a float.
	if got.Balance != "10000.0000000000" || got.Quota != "9500.0000000000" {
		t.Errorf("money = %q / %q, want the seeded decimals unchanged", got.Balance, got.Quota)
	}
	if got.Status != "ACTIVE" {
		t.Errorf("status = %q, want trading's uppercase spelling: the API lowercases it later", got.Status)
	}
	if got.CreatedAt != newer {
		t.Errorf("created_at = %d, want the bigint nanos trading stored: %d", got.CreatedAt, newer)
	}
	if _, ok := states[uuid.New()]; ok {
		t.Error("AccountStates invented a row for an id the view has none for")
	}

	total := got.OpenTotals
	if total.OpenOrders != 1 {
		t.Errorf("open_orders = %d, want 1: a CLOSED order is not still open", total.OpenOrders)
	}
	if total.UsedMargin != "500.0000000000" {
		t.Errorf("used_margin = %q, want only the open order's margin", total.UsedMargin)
	}
	if other := states[foreign]; other.UsedMargin != "9000.0000000000" {
		t.Errorf("wrong per-account aggregate: %+v", other)
	}

	orders, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Limit: 10})
	if err != nil {
		t.Fatalf("Orders: %v", err)
	}
	if len(orders) != 2 {
		t.Fatalf("Orders returned %d rows, want both seeded orders: %+v", len(orders), orders)
	}
	if orders[0].OrderID != open || orders[1].OrderID != closed {
		t.Errorf("newest first: got %v then %v, want %v then %v",
			orders[0].OrderID, orders[1].OrderID, open, closed)
	}
	if orders[0].Close != nil {
		t.Errorf("an OPEN order came back with a close: %+v", orders[0].Close)
	}
	if orders[0].AccountID != accountID || orders[0].Symbol != "GBPJPY" || orders[0].Side != "BUY" || orders[0].Amount != 100 {
		t.Errorf("open order = %+v, want the seeded row", orders[0])
	}
	if orders[0].OpenPrice != "1000.0000000000" || orders[0].Margin != "500.0000000000" {
		t.Errorf("open order money = %q / %q, want 10 decimals", orders[0].OpenPrice, orders[0].Margin)
	}
	if orders[0].CreatedAt != newer {
		t.Errorf("open order created_at = %d, want %d", orders[0].CreatedAt, newer)
	}

	end := orders[1].Close
	if end == nil {
		t.Fatal("a CLOSED order came back with no close: the LEFT JOIN is the only place this service learns what a close paid")
	}
	if end.ClosePrice != "1200.2500000000" || end.BalanceChange != "200.7500000000" {
		t.Errorf("close money = %q / %q, want the seeded decimals", end.ClosePrice, end.BalanceChange)
	}
	if end.Source != "GATEWAY_USER" {
		t.Errorf("close source = %q, want who the gateway said it was", end.Source)
	}
	if end.CreatedAt != newer {
		t.Errorf("close created_at = %d, want %d", end.CreatedAt, newer)
	}

	// Filters, singly and together. A filter that silently did nothing would
	// answer a page the client believes it narrowed.
	openOnly, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Statuses: []string{"OPEN"}, Limit: 10})
	if err != nil {
		t.Fatalf("Orders (status filter): %v", err)
	}
	if len(openOnly) != 1 || openOnly[0].OrderID != open {
		t.Errorf("status=OPEN returned %+v, want the open order only", openOnly)
	}
	bySymbol, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Symbol: "EURUSD", Limit: 10})
	if err != nil {
		t.Fatalf("Orders (symbol filter): %v", err)
	}
	if len(bySymbol) != 1 || bySymbol[0].OrderID != closed {
		t.Errorf("symbol=EURUSD returned %+v, want the EURUSD order only", bySymbol)
	}
	both, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Symbol: "EURUSD", Statuses: []string{"OPEN"}, Limit: 10})
	if err != nil {
		t.Fatalf("Orders (both filters): %v", err)
	}
	if len(both) != 0 {
		t.Errorf("EURUSD+OPEN returned %+v, want nothing", both)
	}

	// Paging: a page continues strictly older than the row a cursor names, and a
	// page boundary in the middle of identical timestamps still advances, because
	// the keyset carries the order id as well.
	page, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Limit: 1})
	if err != nil {
		t.Fatalf("Orders (first page): %v", err)
	}
	if len(page) != 1 || page[0].OrderID != open {
		t.Fatalf("first page = %+v, want exactly one newest order", page)
	}
	next, err := reader.Orders(ctx, OrdersQuery{
		AccountIDs: []uuid.UUID{accountID},
		KeyNanos:   page[0].CreatedAt,
		KeyOrderID: page[0].OrderID,
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Orders (second page): %v", err)
	}
	if len(next) != 1 || next[0].OrderID != closed {
		t.Errorf("second page = %+v, want the older order and nothing already seen", next)
	}

	// A second CLOSED order with the identical created_at, which is what a burst of
	// commands in the same instant produces. Only the order id can break that tie:
	// a cursor that carried the timestamp alone would repeat a row or skip one, so
	// paging across the pair has to arrive at the other order exactly once.
	twin := tie(ctx, t, p.seed, accountID, closed)
	one, err := reader.Orders(ctx, OrdersQuery{AccountIDs: []uuid.UUID{accountID}, Statuses: []string{"CLOSED"}, Limit: 1})
	if err != nil {
		t.Fatalf("Orders (tie, first): %v", err)
	}
	if len(one) != 1 {
		t.Fatalf("tie page = %+v, want one row", one)
	}
	rest, err := reader.Orders(ctx, OrdersQuery{
		AccountIDs: []uuid.UUID{accountID},
		Statuses:   []string{"CLOSED"},
		KeyNanos:   one[0].CreatedAt,
		KeyOrderID: one[0].OrderID,
		Limit:      10,
	})
	if err != nil {
		t.Fatalf("Orders (tie, second): %v", err)
	}
	// Two pages of one row each must cover the pair once, in some order: the same
	// row twice means the cursor did not advance, and the same row once means it
	// advanced past something it should have returned.
	seen := map[uuid.UUID]int{one[0].OrderID: 0, rest[0].OrderID: 0}
	for _, o := range append(one, rest...) {
		seen[o.OrderID]++
	}
	if len(seen) != 2 || seen[one[0].OrderID] != 1 || seen[rest[0].OrderID] != 1 {
		t.Errorf("paging across identical timestamps covered %+v, want the two orders exactly once", seen)
	}
	if seen[twin] != 1 || seen[closed] != 1 {
		t.Errorf("paging across identical timestamps covered %+v, want %v and %v exactly once", seen, twin, closed)
	}

	// An account id nobody binds reads as no orders, and an empty set is not a
	// query at all: GET /orders for a user with no accounts answers an empty page.
	if got, err := reader.Orders(ctx, OrdersQuery{AccountIDs: nil, Limit: 10}); err != nil || got != nil {
		t.Errorf("Orders with no accounts = %+v %v, want nothing and no error", got, err)
	}

	// The only way to check an order id: which account it belongs to. Another
	// user's order answers ErrNoOrder, which is what stops a close probing ids.
	if id, err := reader.OrderAccount(ctx, closed); err != nil || id != accountID {
		t.Errorf("OrderAccount = %v %v, want %v", id, err, accountID)
	}
	if _, err := reader.OrderAccount(ctx, uuid.New()); !errors.Is(err, ErrNoOrder) {
		t.Errorf("OrderAccount for an unknown id = %v, want ErrNoOrder", err)
	}
}

// TestTradingRoleCannotWrite is the point of the read-only role: the gateway's
// pool must fail to write in the database, not merely avoid it in review. It is
// skipped when TRADING_DATABASE_URL is not the fxts_gateway role, since then the
// DSN is not the one any deployment uses.
func TestTradingRoleCannotWrite(t *testing.T) {
	ctx := context.Background()
	p := connectPair(ctx, t)

	var who string
	if err := p.trade.Pool.QueryRow(ctx, `SELECT current_user`).Scan(&who); err != nil {
		t.Fatalf("current_user: %v", err)
	}
	if who != "fxts_gateway" {
		t.Skipf("TRADING_DATABASE_URL connects as %q, not the read-only role fxts_gateway", who)
	}

	for _, stmt := range []string{
		`INSERT INTO accounts (account_id, user_id, balance, quota, created_at, updated_at) VALUES (gen_random_uuid(), gen_random_uuid(), 1, 1, 1, 1)`,
		`UPDATE accounts SET balance = 0`,
		`DELETE FROM orders`,
		`INSERT INTO gateway_accounts (account_id, balance, quota, status, created_at, updated_at) VALUES (gen_random_uuid(), 1, 1, 'ACTIVE', 1, 1)`,
	} {
		_, err := p.trade.Pool.Exec(ctx, stmt)
		if err == nil {
			t.Errorf("%q succeeded through the gateway role: the grant is wider than SELECT on the views", firstWord(stmt))
			continue
		}
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) {
			t.Errorf("%q failed with %v, want a permission error", firstWord(stmt), err)
			continue
		}
		// 42501 is insufficient_privilege; 42P01 says the view does not exist at
		// all, which is the other way a write into the published shape fails.
		if pgErr.Code != "42501" && pgErr.Code != "42P01" {
			t.Errorf("%q failed with SQLSTATE %s (%s), want a refusal of the privilege", firstWord(stmt), pgErr.Code, pgErr.Message)
		}
	}
}

// TestRequireViewsRejectsTheWrongDatabase is the failure a maintainer actually
// hits: TRADING_DATABASE_URL pointed at this service's own Postgres, which has
// every table and none of the views. The error has to name the views and say
// where they come from, rather than reporting an unreachable database or, worse,
// answering empty pages forever.
func TestRequireViewsRejectsTheWrongDatabase(t *testing.T) {
	itest.Require(t)

	ctx := context.Background()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set")
	}

	db, err := OpenTrading(ctx, dsn, 1)
	if err != nil {
		t.Fatalf("OpenTrading: %v", err)
	}
	defer db.Close()

	err = db.RequireViews(ctx)
	if err == nil {
		t.Fatal("RequireViews passed against this service's own database, which publishes no views")
	}
	for _, name := range gatewayViews {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("RequireViews error %q does not name the missing %s", err, name)
		}
	}
	// The fix is a script in the other repository, so the message says so: this is
	// the error a person reads once and then acts on.
	if !strings.Contains(err.Error(), "readonly-role.sql") {
		t.Errorf("RequireViews error %q does not say how to create the views", err)
	}
}

type seedOrder struct {
	orderID uuid.UUID
	created int64
	symbol  string
	margin  string
	status  string
	close   *seedClose
}

type seedClose struct {
	closeID uuid.UUID
	quote   string
	change  string
	source  string
	created int64
}

// seedTrading puts an account and its orders into fxts_trading's own tables, the
// way its execution engine would. The numbers are arbitrary but fixed, so every
// assertion above can name the exact decimal string it expects back.
func seedTrading(ctx context.Context, t *testing.T, pool *pgxpool.Pool, accountID uuid.UUID, created int64, orders []seedOrder) {
	t.Helper()

	if _, err := pool.Exec(ctx,
		`INSERT INTO accounts (account_id, user_id, balance, quota, status, created_at, updated_at)
		 VALUES ($1, gen_random_uuid(), 10000.0000000000, 9500.0000000000, 'ACTIVE', $2, $2)`,
		pguuid.To(accountID), created); err != nil {
		t.Fatalf("seed account: %v", err)
	}
	for _, o := range orders {
		if _, err := pool.Exec(ctx,
			`INSERT INTO orders (order_id, account_id, symbol, side, amount, order_quote, margin, status, created_at, updated_at)
			 VALUES ($1, $2, $3, 'BUY', 100, 1000.0000000000, $4, $5, $6, $6)`,
			pguuid.To(o.orderID), pguuid.To(accountID), o.symbol, o.margin, o.status, o.created); err != nil {
			t.Fatalf("seed order: %v", err)
		}
		if o.close == nil {
			continue
		}
		if _, err := pool.Exec(ctx,
			`INSERT INTO closes (close_id, order_id, account_id, symbol, amount, close_quote, balance_change, source, created_at)
			 VALUES ($1, $2, $3, $4, 100, $5, $6, $7, $8)`,
			pguuid.To(o.close.closeID), pguuid.To(o.orderID), pguuid.To(accountID), o.symbol,
			o.close.quote, o.close.change, o.close.source, o.close.created); err != nil {
			t.Fatalf("seed close: %v", err)
		}
	}
}

// tie adds a second CLOSED order with the identical created_at, which is what a
// burst of commands in the same millisecond produces, and returns its order id:
// only the order id can break that tie.
func tie(ctx context.Context, t *testing.T, pool *pgxpool.Pool, accountID, twinOf uuid.UUID) uuid.UUID {
	t.Helper()

	var created int64
	var symbol string
	if err := pool.QueryRow(ctx, `SELECT created_at, symbol FROM orders WHERE order_id = $1`, pguuid.To(twinOf)).Scan(&created, &symbol); err != nil {
		t.Fatalf("read the tied order: %v", err)
	}
	twin := uuid.New()
	if _, err := pool.Exec(ctx,
		`INSERT INTO orders (order_id, account_id, symbol, side, amount, order_quote, margin, status, created_at, updated_at)
		 VALUES ($1, $2, $3, 'SELL', 100, 1000.0000000000, 250.0000000000, 'CLOSED', $4, $4)`,
		pguuid.To(twin), pguuid.To(accountID), symbol, created); err != nil {
		t.Fatalf("seed the tied order: %v", err)
	}
	// Trading never leaves a CLOSED order without a close, so the twin gets one:
	// a row that cannot exist would make the LEFT JOIN look safer than it is.
	if _, err := pool.Exec(ctx,
		`INSERT INTO closes (close_id, order_id, account_id, symbol, amount, close_quote, balance_change, source, created_at)
		 VALUES (gen_random_uuid(), $1, $2, $3, 100, 980.0000000000, -20.0000000000, 'GATEWAY_USER', $4)`,
		pguuid.To(twin), pguuid.To(accountID), symbol, created); err != nil {
		t.Fatalf("seed the tied order's close: %v", err)
	}
	return twin
}

func firstWord(stmt string) string {
	return strings.Fields(stmt)[0] + " " + strings.Fields(stmt)[1]
}

func TestEnsureBindingConvergesOnOneID(t *testing.T) {
	ctx := context.Background()
	p := connectPair(ctx, t)
	user := uuid.New()
	name := "ensure-" + user.String()
	if _, err := NewUsers(p.db).Create(ctx, user, name, name+"@example.com", "hash", model.RoleUser); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = p.db.Pool.Exec(ctx, "DELETE FROM account_bindings WHERE user_id=$1", pguuid.To(user))
		_ = NewUsers(p.db).Delete(ctx, user)
	})
	store := NewBindings(p.db)
	ids := make(chan model.AccountBinding, 2)
	errs := make(chan error, 2)
	start := make(chan struct{})
	for _, alias := range []string{"Main", "MAIN"} {
		go func() { <-start; b, err := store.EnsureBinding(ctx, uuid.New(), user, alias); ids <- b; errs <- err }()
	}
	close(start)
	a, b := <-ids, <-ids
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	if a.AccountID == uuid.Nil() || a != b {
		t.Fatalf("concurrent ensure returned different bindings: %+v / %+v", a, b)
	}
	if n := countRows(ctx, t, p.db, "account_bindings WHERE user_id=$1", pguuid.To(user)); n != 1 {
		t.Fatalf("binding count = %d", n)
	}
}
