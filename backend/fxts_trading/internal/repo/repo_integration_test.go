package repo

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"

	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/exec"
	"fxts_trading/internal/metrics"
	"fxts_trading/internal/model"
)

// These tests need a real PostgreSQL, because everything they assert is decided
// by PostgreSQL: the row locks, the conditional guards, the unique indexes, and
// what two transactions racing one account actually produce. A fake could only
// re-state the expectation it was written from.
//
// Run them against the compose stack:
//
//	podman compose up -d postgres
//	INTEGRATION=1 go test ./internal/repo/ -race
const defaultTestDatabaseURL = "postgres://fxts:fxts@127.0.0.1:5433/fxts_trading"

func testDatabaseURL(t *testing.T) string {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		return defaultTestDatabaseURL
	}
	return url
}

func testDB(t *testing.T) *DB {
	t.Helper()
	if os.Getenv("INTEGRATION") != "1" {
		t.Skip("set INTEGRATION=1 to run against a real PostgreSQL")
	}

	db, err := Open(context.Background(), testDatabaseURL(t), 16)
	require.NoError(t, err)
	t.Cleanup(db.Close)
	return db
}

func command(ct wire.CommandType, source string) wire.Command {
	return wire.Command{
		CommandID:   uuid.NewV7(),
		CommandType: ct,
		Source:      source,
		Timestamp:   wire.Nano(time.Now().UnixNano()),
	}
}

func createItem(account, user uuid.UUID, balance string) model.Item {
	return model.Item{
		Command: command(wire.CreateAccount, wire.SourceUser),
		Kind:    model.KindCreate,
		Account: account,
		UserID:  user,
		Balance: decimal.RequireFromString(balance),
	}
}

func updateItem(account uuid.UUID, delta string) model.Item {
	return model.Item{
		Command: command(wire.UpdateBalance, wire.SourceUser),
		Kind:    model.KindUpdate,
		Account: account,
		Delta:   decimal.RequireFromString(delta),
	}
}

func deleteItem(account uuid.UUID) model.Item {
	return model.Item{
		Command: command(wire.DeleteAccount, wire.SourceUser),
		Kind:    model.KindDelete,
		Account: account,
	}
}

func placeItem(account uuid.UUID, order uuid.UUID, symbol, side string, amount int64, price string) model.Item {
	payload := wire.PlaceOrderPayload{Symbol: symbol, Side: side, Amount: amount}
	p := decimal.RequireFromString(price)
	return model.Item{
		Command: command(wire.PlaceOrder, wire.SourceUser),
		Kind:    model.KindPlace,
		Account: account,
		OrderID: order,
		Symbol:  symbol,
		Side:    side,
		Amount:  amount,
		Price:   p,
		Margin:  payload.Margin(p),
		RecvAt:  time.Now(),
	}
}

func closeItem(account, order, closeID uuid.UUID, source string) model.Item {
	return model.Item{
		Command: command(wire.CloseOrder, source),
		Kind:    model.KindClose,
		Account: account,
		OrderID: order,
		CloseID: closeID,
		RecvAt:  time.Now(),
	}
}

// readAt is the instant the engine read the message, which is what a row's recv_at
// holds. A test that asserts recv_at sets it rather than trusting the helper's clock.
func readAt(it model.Item, at time.Time) model.Item {
	it.RecvAt = at
	return it
}

// unread is a command nobody timed: its row must carry no recv_at rather than an
// instant that was never measured.
func unread(it model.Item) model.Item {
	it.RecvAt = time.Time{}
	return it
}

// fixedQuote prices every symbol at the same pair, stamped now: these tests are
// about the database, and a moving price would make the arithmetic unknowable.
func fixedQuote(ask, bid string) model.QuoteAt {
	return func(symbol string, now time.Time) (wire.Quote, error) {
		return wire.Quote{
			Symbol:    symbol,
			Ask:       wire.NewAmount(decimal.RequireFromString(ask)),
			Bid:       wire.NewAmount(decimal.RequireFromString(bid)),
			Timestamp: now.UnixNano(),
		}, nil
	}
}

// snapshot reads the ledger straight from the tables, so every assertion below is
// about what PostgreSQL holds rather than about what the applier returned.
type snapshot struct {
	Balance decimal.Decimal
	Quota   decimal.Decimal
	Status  string
	Open    int
	Closes  int
}

func (d *DB) snapshot(t *testing.T, account uuid.UUID) snapshot {
	t.Helper()
	var s snapshot
	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT balance, quota, status FROM accounts WHERE account_id = $1`,
		pguuid.To(account)).Scan(&s.Balance, &s.Quota, &s.Status))

	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		pguuid.To(account)).Scan(&s.Open))

	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT count(*) FROM closes WHERE account_id = $1`,
		pguuid.To(account)).Scan(&s.Closes))
	return s
}

// marginHeld is the margin still locked by open orders, which is the only thing
// quota is supposed to mean.
func (d *DB) marginHeld(t *testing.T, account uuid.UUID) wire.Money {
	t.Helper()
	var total wire.Money
	require.NoError(t, d.pool.QueryRow(context.Background(), `
		SELECT COALESCE(sum(margin), 0) FROM orders WHERE account_id = $1 AND status = 'OPEN'`,
		pguuid.To(account)).Scan(&total))
	return total
}

// The invariant the whole design exists to preserve: quota is balance minus what
// is locked, and it survives every command, every batch and every race.
func assertQuotaInvariant(t *testing.T, d *DB, account uuid.UUID) {
	t.Helper()
	s := d.snapshot(t, account)
	require.True(t, s.Quota.Equal(s.Balance.Sub(d.marginHeld(t, account))),
		"account %s: quota %s, balance %s, margin held %s", account, s.Quota, s.Balance, d.marginHeld(t, account))
}

// The measurement pair a command's row carries: when this process read the message,
// and when the transaction that wrote the row committed. Both are nullable, so a NULL
// is a value these report rather than a zero.
func orderTimes(t *testing.T, db *DB, order uuid.UUID) (recv, commit *int64) {
	t.Helper()
	var r, c pgtype.Int8
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT recv_at, commit_at FROM orders WHERE order_id = $1`, pguuid.To(order)).
		Scan(&r, &c))
	return int8Value(r), int8Value(c)
}

func closeTimes(t *testing.T, db *DB, closeID uuid.UUID) (recv, commit *int64) {
	t.Helper()
	var r, c pgtype.Int8
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT recv_at, commit_at FROM closes WHERE close_id = $1`, pguuid.To(closeID)).
		Scan(&r, &c))
	return int8Value(r), int8Value(c)
}

func int8Value(v pgtype.Int8) *int64 {
	if !v.Valid {
		return nil
	}
	return &v.Int64
}

func TestOpenAppliesTheSchemaIdempotently(t *testing.T) {
	db := testDB(t)

	// A second Open against the same database is what a restart is, and it must
	// change nothing: CREATE TABLE IF NOT EXISTS is the whole migration story.
	again, err := Open(context.Background(), db.pool.Config().ConnString(), 4)
	require.NoError(t, err)
	t.Cleanup(again.Close)

	for _, table := range []string{"accounts", "orders", "closes", "balance_movements"} {
		var n int
		require.NoError(t, db.pool.QueryRow(context.Background(),
			`SELECT count(*) FROM information_schema.tables WHERE table_name = $1`, table).Scan(&n))
		require.Equal(t, 1, n, table)
	}
}

func TestCreateAccountSeedsQuotaFromBalance(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()

	outcomes, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000.25")})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, outcomes[0].Status)

	s := db.snapshot(t, account)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("1000.25")),
		"an unused account has nothing locked, so its quota starts as its balance")
	require.Equal(t, "ACTIVE", s.Status)

	// The same command arriving twice is a replay: OK, and the balance is untouched.
	outcomes, err = db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "9999")})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, outcomes[0].Status)

	s = db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000.25")),
		"a replay must not re-apply the balance, even a different one")

	data, ok := outcomes[0].Data.(wire.AccountData)
	require.True(t, ok)
	require.True(t, data.Duplicate, "the sender is told it is a replay rather than a new account")
}

func TestCreateAccountUnderAnotherUserIsRefused(t *testing.T) {
	db := testDB(t)
	account := uuid.NewV7()

	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, uuid.NewV7(), "100")})
	require.NoError(t, err)

	// The batch cannot answer per item, so it rolls back and says so.
	outcomes, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, uuid.NewV7(), "100")})
	require.Nil(t, outcomes)
	require.ErrorIs(t, err, model.ErrRollback)

	// The drain names it.
	outcome, err := db.ApplyOne(context.Background(), createItem(account, uuid.NewV7(), "100"), nil)
	require.NoError(t, err, "a business refusal is an answer, not an error to retry")
	require.Equal(t, wire.StatusRejected, outcome.Status)
	require.Equal(t, wire.CodeValidation, outcome.Code)
}

func TestUpdateBalanceMovesBothFields(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A withdrawal is allowed to go below zero: the balance is the operator's
	// number, not ours to clamp.
	_, err = db.ApplyAccount(context.Background(), []model.Item{updateItem(account, "-1500")})
	require.NoError(t, err)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("-500")))
	require.True(t, s.Quota.Equal(decimal.RequireFromString("-500")),
		"quota tracks balance so the next order sees the withdrawal")
	assertQuotaInvariant(t, db, account)
}

func TestPlaceThenCloseIsExactlyReversible(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")
	outcomes, err := db.ApplyPlace(context.Background(), []model.Item{item})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, outcomes[0].Status)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000")),
		"opening a position moves quota, not balance")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("989.1488")))
	assertQuotaInvariant(t, db, account)

	// Closing at a higher price pays the move: 100 units of a 0.01488 rise. The
	// margin comes back as well, but as free margin — it was never subtracted from
	// balance, so it must not be added back to it.
	closeID := uuid.NewV7()
	outcomes, err = db.ApplyClose(context.Background(),
		[]model.Item{closeItem(account, order, closeID, wire.SourceUser)}, fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, outcomes[0].Status)

	data := outcomes[0].Data.(wire.CloseData)
	require.Equal(t, "10.8512000000", wire.Text(data.MarginReturned.Money), "the margin stored at open is what comes back")
	require.Equal(t, "1.1000000000", wire.Text(data.CloseQuote.Money), "a BUY closes against the ask")
	require.Equal(t, "1.4880000000", wire.Text(data.BalanceChange.Money),
		"balance moves by the PnL only; the margin returns to quota")

	s = db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")))
	require.True(t, s.Quota.Equal(s.Balance), "nothing is locked once the position is closed")
	require.Equal(t, 0, s.Open)
	require.Equal(t, 1, s.Closes)
}

func TestAShortProfitsWhenThePriceFalls(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	// A SELL opens at the bid and closes at the bid: margin 10.85, and the move is
	// inverted, so a fall is a gain.
	_, err = db.ApplyPlace(context.Background(), []model.Item{placeItem(account, order, "EURUSD", "SELL", 100, "1.08500")})
	require.NoError(t, err)

	outcomes, err := db.ApplyClose(context.Background(),
		[]model.Item{closeItem(account, order, uuid.NewV7(), wire.SourceUser)}, fixedQuote("1.08510", "1.07990"))
	require.NoError(t, err)

	data := outcomes[0].Data.(wire.CloseData)
	require.Equal(t, "1.0799000000", wire.Text(data.CloseQuote.Money), "a SELL closes against the bid")
	require.Equal(t, "0.5100000000", wire.Text(data.BalanceChange.Money), "a falling price is a gain for a short")

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1000.51")))
}

func TestQuotaRefusesAnOrderTheAccountCannotFund(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "5")})
	require.NoError(t, err)

	// margin is 10.8512 against a quota of 5.
	item := placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")

	outcomes, err := db.ApplyPlace(context.Background(), []model.Item{item})
	require.NoError(t, err, "a refused order is an answer, not a failed transaction")
	require.Equal(t, wire.StatusRejected, outcomes[0].Status)
	require.Equal(t, wire.CodeInsufficientQuota, outcomes[0].Code)

	// The one-at-a-time path reaches the same answer, because it is the same read of
	// the same row. Paths must not disagree about what the ledger says.
	outcome, err := db.ApplyOne(context.Background(), item, nil)
	require.NoError(t, err)
	require.Equal(t, wire.StatusRejected, outcome.Status)
	require.Equal(t, wire.CodeInsufficientQuota, outcome.Code)

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open, "the refused order leaves no row")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("5")))
	assertQuotaInvariant(t, db, account)
}

// A batch is how commands travel, not what they mean. What else is in the same flush
// does not decide an order's answer — with one exception, stated in the second test
// below: an account is judged against the whole demand this flush makes of it.
func TestAPlaceBatchWritesWhatItCanAndAnswersTheRest(t *testing.T) {
	db := testDB(t)
	funded, poor, ghost, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "5"),
	})
	require.NoError(t, err)

	one, two := uuid.NewV7(), uuid.NewV7()
	items := []model.Item{
		placeItem(funded, one, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(poor, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(ghost, uuid.NewV7(), "EURUSD", "BUY", 1, "1.08512"),
		placeItem(funded, two, "EURUSD", "SELL", 100, "1.08500"),
	}

	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err, "a refusal rolls back nothing")
	require.Equal(t, []wire.Status{
		wire.StatusOK, wire.StatusRejected, wire.StatusRejected, wire.StatusOK,
	}, statuses(outcomes), "answers in arrival order, whatever else the batch held")
	require.Equal(t, []wire.Code{
		"", wire.CodeInsufficientQuota, wire.CodeAccountNotFound, "",
	}, codes(outcomes))

	s := db.snapshot(t, funded)
	require.Equal(t, 2, s.Open, "both orders the account could fund were written")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("978.2988")),
		"one deduction of the two margins rather than one statement per order")
	require.Equal(t, 0, db.snapshot(t, poor).Open, "the refused order left no row")
	require.True(t, db.snapshot(t, poor).Quota.Equal(decimal.RequireFromString("5")))
	assertQuotaInvariant(t, db, funded)
	assertQuotaInvariant(t, db, poor)
}

func TestQuotaIsJudgedAgainstTheWholeDemandForOneAccount(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "15")})
	require.NoError(t, err)

	// Each margin is 10.8512: each would fit alone against a quota of 15, and none
	// of them can be accepted once the account is asked for three. Accepting the
	// ones that happen to come first would make the answer depend on the order the
	// commands were written in.
	items := []model.Item{
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
		placeItem(account, uuid.NewV7(), "EURUSD", "BUY", 100, "1.08512"),
	}
	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err)
	require.Equal(t, []wire.Code{
		wire.CodeInsufficientQuota, wire.CodeInsufficientQuota, wire.CodeInsufficientQuota,
	}, codes(outcomes))

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open)
	require.True(t, s.Quota.Equal(decimal.RequireFromString("15")),
		"a demand the account cannot meet takes nothing, not the part that happened to fit")
	assertQuotaInvariant(t, db, account)
}

// Redelivered commands can arrive together rather than one at a time, and two copies
// of one command inside one flush are the same case: one row, one answer each, no
// margin taken twice.
func TestAPlaceBatchOfRedeliveredOrdersWritesOneRow(t *testing.T) {
	db := testDB(t)
	account, fresh, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	other := uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(account, user, "1000"),
		createItem(fresh, other, "1000"),
	})
	require.NoError(t, err)

	order := uuid.NewV7()
	duplicated := uuid.NewV7()
	first, err := db.ApplyPlace(context.Background(),
		[]model.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	// The same order_id twice more, at a price that no longer exists in the feed:
	// the stored row answers, so the replay cannot report numbers the database never
	// used. The third copy differs only in side, which is an id collision. The last
	// two are one command that has not been written yet, arriving twice in one flush.
	items := []model.Item{
		placeItem(account, order, "EURUSD", "BUY", 100, "9.99999"),
		placeItem(account, order, "EURUSD", "BUY", 100, "9.99999"),
		placeItem(account, order, "EURUSD", "SELL", 100, "9.99999"),
		placeItem(fresh, duplicated, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(fresh, duplicated, "EURUSD", "BUY", 100, "1.99999"),
	}

	outcomes, err := db.ApplyPlace(context.Background(), items)
	require.NoError(t, err)
	require.Equal(t, []wire.Status{
		wire.StatusOK, wire.StatusOK, wire.StatusRejected, wire.StatusOK, wire.StatusOK,
	}, statuses(outcomes))
	require.Equal(t, []wire.Code{"", "", wire.CodeOrderConflict, "", ""}, codes(outcomes))
	require.Equal(t, outcomes[3].Data, outcomes[4].Data)
	require.Equal(t, first[0].Data, outcomes[0].Data,
		"a replay answers with the stored row, not with the price it was re-priced at")

	require.Equal(t, 1, db.snapshot(t, account).Open, "the order row exists once")
	require.True(t, db.snapshot(t, account).Quota.Equal(decimal.RequireFromString("989.1488")),
		"the margin was taken once")
	require.Equal(t, 1, db.snapshot(t, fresh).Open)
	require.True(t, db.snapshot(t, fresh).Quota.Equal(decimal.RequireFromString("989.1488")))
	assertQuotaInvariant(t, db, account)
	assertQuotaInvariant(t, db, fresh)
}

// A close batch behaves the same way, and its refusals are the ones a sender can act
// on: an order that is not open, an order that belongs to someone else, a symbol
// nobody is quoting.
func TestACloseBatchClosesWhatItCanAndAnswersTheRest(t *testing.T) {
	db := testDB(t)
	a, b, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(a, user, "1000"),
		createItem(b, uuid.NewV7(), "1000"),
	})
	require.NoError(t, err)

	orderA, orderB, unquoted := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err = db.ApplyPlace(context.Background(), []model.Item{
		placeItem(a, orderA, "EURUSD", "BUY", 100, "1.08512"),
		placeItem(a, unquoted, "GBPUSD", "BUY", 10, "1.20000"),
		placeItem(b, orderB, "EURUSD", "SELL", 100, "1.08500"),
	})
	require.NoError(t, err)

	// b's position is already closed, by a close_id this batch carries again.
	committed := uuid.NewV7()
	_, err = db.ApplyClose(context.Background(),
		[]model.Item{closeItem(b, orderB, committed, wire.SourceUser)}, quotesExcept("GBPUSD"))
	require.NoError(t, err)

	items := []model.Item{
		closeItem(a, orderA, uuid.NewV7(), wire.SourceUser),
		closeItem(a, unquoted, uuid.NewV7(), wire.SourceUser),
		closeItem(b, orderB, committed, wire.SourceUser),
		closeItem(b, orderB, uuid.NewV7(), wire.SourceUser),
		closeItem(a, orderB, uuid.NewV7(), wire.SourceUser),
		closeItem(a, uuid.NewV7(), uuid.NewV7(), wire.SourceUser),
	}
	outcomes, err := db.ApplyClose(context.Background(), items, quotesExcept("GBPUSD"))
	require.NoError(t, err)
	require.Equal(t, []wire.Status{
		wire.StatusOK, wire.StatusRejected, wire.StatusOK,
		wire.StatusRejected, wire.StatusRejected, wire.StatusRejected,
	}, statuses(outcomes))
	require.Equal(t, []wire.Code{
		"", wire.CodeNoQuote, "",
		wire.CodeOrderNotOpen, wire.CodeOrderConflict, wire.CodeOrderNotOpen,
	}, codes(outcomes))

	// The replay reports what was credited, and no post-state it did not read.
	data := outcomes[2].Data.(wire.CloseData)
	require.Equal(t, "-1.4900000000", wire.Text(data.BalanceChange.Money),
		"the stored close row is the truth about what was credited")
	require.Nil(t, data.BalanceAfter, "a replay reads the close row, not the account row")
	raw, err := json.Marshal(outcomes[2].Data)
	require.NoError(t, err)
	require.NotContains(t, string(raw), "balance_after")

	s := db.snapshot(t, a)
	require.Equal(t, 1, s.Open, "an unpriced close leaves the position open, as a one-at-a-time close does")
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")))
	assertQuotaInvariant(t, db, a)

	s = db.snapshot(t, b)
	require.Equal(t, 1, s.Closes, "one close row for one order, whatever the batch carried")
	require.True(t, s.Balance.Equal(decimal.RequireFromString("998.51")))
	assertQuotaInvariant(t, db, b)
}

// Two copies of one close inside one flush credit the position once, and the second
// copy reports the numbers the first one actually wrote.
func TestACloseBatchOfTheSameCloseCreditsOnce(t *testing.T) {
	db := testDB(t)
	account, user, order, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(),
		[]model.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	items := []model.Item{
		closeItem(account, order, closeID, wire.SourceUser),
		closeItem(account, order, closeID, wire.SourceUser),
	}
	outcomes, err := db.ApplyClose(context.Background(), items, fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)
	require.Equal(t, []wire.Status{wire.StatusOK, wire.StatusOK}, statuses(outcomes))

	first := outcomes[0].Data.(wire.CloseData)
	second := outcomes[1].Data.(wire.CloseData)
	require.Equal(t, "1.4880000000", wire.Text(first.BalanceChange.Money))
	require.Equal(t, first.Symbol, second.Symbol)
	require.Equal(t, first.MarginReturned, second.MarginReturned)
	require.Equal(t, first.BalanceChange, second.BalanceChange)
	require.NotNil(t, first.BalanceAfter, "the copy that wrote the close reports the account's post-state")
	require.Nil(t, second.BalanceAfter, "the copy that wrote nothing cannot report one")

	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Closes)
	require.True(t, s.Balance.Equal(decimal.RequireFromString("1001.488")), "credited once")
	assertQuotaInvariant(t, db, account)
}

// The account batch is the one that still answers as a whole: a conditional statement
// cannot say whether an account is missing, deleted, or holding positions, so the
// transaction rolls back and the drain names each command. Provisioning commands are
// not the hot path, and the drain costs nothing they do not need.
func TestAnAccountBatchRollsBackForTheDrainToDiagnose(t *testing.T) {
	db := testDB(t)
	funded, poor, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(funded, user, "1000"),
		createItem(poor, user, "1"),
	})
	require.NoError(t, err)

	// A create that replays, an update of an account that does not exist, and a
	// delete that would have succeeded: the guard cannot say which reason it refused
	// for, so the transaction rolls back and nothing this batch held is written.
	items := []model.Item{
		createItem(funded, user, "1000"),
		updateItem(uuid.NewV7(), "10"),
		deleteItem(poor),
	}
	_, err = db.ApplyAccount(context.Background(), items)
	require.ErrorIs(t, err, model.ErrRollback)
	require.True(t, db.snapshot(t, poor).Balance.Equal(decimal.RequireFromString("1")),
		"the batch committed nothing, including the commands that were valid")

	// The drain is what turns that into answers: the same items, one at a time, each
	// with its own reason, in arrival order.
	codes := []wire.Code{}
	for _, it := range items {
		outcome, err := db.ApplyOne(context.Background(), it, nil)
		require.NoError(t, err)
		codes = append(codes, outcome.Code)
	}
	require.Equal(t, []wire.Code{"", wire.CodeAccountNotFound, ""}, codes)

	require.True(t, db.snapshot(t, funded).Balance.Equal(decimal.RequireFromString("1000")),
		"a replayed create changed nothing")
	require.Equal(t, "DELETED", db.snapshot(t, poor).Status,
		"the delete that was valid on its own is what the drain made it")
	assertQuotaInvariant(t, db, funded)
	assertQuotaInvariant(t, db, poor)
}

func statuses(outcomes []model.Outcome) []wire.Status {
	out := make([]wire.Status, 0, len(outcomes))
	for _, o := range outcomes {
		out = append(out, o.Status)
	}
	return out
}

func codes(outcomes []model.Outcome) []wire.Code {
	out := make([]wire.Code, 0, len(outcomes))
	for _, o := range outcomes {
		out = append(out, o.Code)
	}
	return out
}

// quotesExcept prices every symbol but the named one, which is how a batch with one
// unpriced position is built: a symbol nobody quotes is that order's answer, not the
// batch's.
func quotesExcept(unpriced string) model.QuoteAt {
	fixed := fixedQuote("1.10000", "1.09990")
	return func(symbol string, now time.Time) (wire.Quote, error) {
		if symbol == unpriced {
			return wire.Quote{}, wire.Rejectf(wire.CodeNoQuote, "no quote for %s", symbol)
		}
		return fixed(symbol, now)
	}
}

// Two workers racing one account is the case the ADRs make Postgres responsible
// for. Nothing here can be decided without a real database: whether a loser sees
// the winner's commit, and whether any two transactions can deadlock.
func TestConcurrentCommandsOnOneAccount(t *testing.T) {
	db := testDB(t)
	account, user := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "10000")})
	require.NoError(t, err)

	const workers = 8
	const perWorker = 12

	var wg sync.WaitGroup
	errs := make(chan error, workers*perWorker)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			ctx := context.Background()
			for i := 0; i < perWorker; i++ {
				order := uuid.NewV7()
				item := placeItem(account, order, "EURUSD", "BUY", 10, "1.08512")

				// Half the workers use the batch path and half the drain path, so the
				// two lock orders meet each other on the same rows.
				if w%2 == 0 {
					outcomes, err := db.ApplyPlace(ctx, []model.Item{item})
					if err != nil {
						errs <- err
						continue
					}
					if outcomes[0].Status != wire.StatusOK {
						errs <- fmt.Errorf("unexpected status %s", outcomes[0].Status)
						continue
					}
				} else {
					outcome, err := db.ApplyOne(ctx, item, nil)
					if err != nil {
						errs <- err
						continue
					}
					if outcome.Status != wire.StatusOK {
						errs <- fmt.Errorf("unexpected status %s code %s", outcome.Status, outcome.Code)
						continue
					}
				}

				// Close half of what we opened, so the credit path races too.
				if i%2 == 0 {
					if _, err := db.ApplyOne(ctx, closeItem(account, order, uuid.NewV7(), wire.SourceUser),
						fixedQuote("1.08520", "1.08510")); err != nil {
						errs <- err
					}
				}
			}
		}(w)
	}
	wg.Wait()
	close(errs)

	for err := range errs {
		require.False(t, exec.IsInfra(err),
			"a serialization or deadlock failure should have been retried by the engine, not left here: %v", err)
		require.NotErrorIs(t, err, model.ErrRollback,
			"every worker was opening orders this account could fund, so nothing should have been refused: %v", err)
		require.NoError(t, err)
	}

	s := db.snapshot(t, account)
	require.Equal(t, workers*perWorker/2, s.Open, "half the orders are still open")
	require.Equal(t, workers*perWorker/2, s.Closes)
	assertQuotaInvariant(t, db, account)

	// Every order exists exactly once, whatever the interleaving.
	var rows int
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM orders WHERE account_id = $1`, pguuid.To(account)).Scan(&rows))
	require.Equal(t, workers*perWorker, rows)
}

func TestDeadlockBetweenTwoAccountsIsPossibleAndRetryable(t *testing.T) {
	db := testDB(t)
	user := uuid.NewV7()
	a, b := uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{
		createItem(a, user, "1000"),
		createItem(b, user, "1000"),
	})
	require.NoError(t, err)

	// Both batches touch both accounts. Sorted order makes a deadlock impossible,
	// so the only failures here should be serialization conflicts — which are the
	// failures the engine is built to retry.
	var wg sync.WaitGroup
	codes := make(chan string, 20)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := db.ApplyPlace(context.Background(), []model.Item{
				placeItem(a, uuid.NewV7(), "EURUSD", "BUY", 10, "1.08512"),
				placeItem(b, uuid.NewV7(), "EURUSD", "BUY", 10, "1.08512"),
			})
			if err != nil {
				var pgErr *pgconn.PgError
				if errors.As(err, &pgErr) {
					codes <- pgErr.Code
				} else {
					codes <- "OTHER"
				}
			}
		}()
	}
	wg.Wait()
	close(codes)

	for code := range codes {
		require.NotEqual(t, "40P01", code,
			"both paths lock accounts in sorted order, so a deadlock means that ordering is broken")
		require.NotEqual(t, "OTHER", code,
			"a guard cannot refuse an order this well-funded: %v", code)
		require.True(t, exec.InfraCodes[code], "only a retryable conflict may surface here, got %s", code)
	}

	assertQuotaInvariant(t, db, a)
	assertQuotaInvariant(t, db, b)
}

func TestNumericKeepsEveryDecimalItCanStore(t *testing.T) {
	db := testDB(t)
	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	// The widest value the column shape accepts, at full precision.
	wide := decimal.RequireFromString("9999999999999999999999999999.9999999999")
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, wide.String())})
	require.NoError(t, err)

	// The smallest thing the wire can express: one unit of a five-decimal quote.
	// The margin it locks is a hundredth of that, and the column still holds it —
	// rounding it to zero would turn a real order into a free one.
	_, err = db.ApplyPlace(context.Background(), []model.Item{
		placeItem(account, order, "EURUSD", "BUY", 1, "0.00001"),
	})
	require.NoError(t, err)

	s := db.snapshot(t, account)
	require.True(t, s.Balance.Equal(wide),
		"a balance this large must come back exactly, because it is a number we were asked to hold")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("9999999999999999999999999999.9999989999")),
		"the smallest margin the wire can express must not round to zero")

	var stored wire.Money
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT order_quote FROM orders WHERE order_id = $1`, pguuid.To(order)).Scan(&stored))
	require.True(t, stored.Equal(decimal.RequireFromString("0.00001")),
		"the quote we recorded is the quote that arrived, to the last decimal")

	assertQuotaInvariant(t, db, account)
}

// gatewayColumns is the read contract fxts_gateway codes against (docs/adr/fxts_trading/0012).
// It is written out here rather than derived from schema.sql so that renaming or
// dropping a column is a test failure and not a silent break of a service that
// reads this database through a role with SELECT on nothing else.
var gatewayColumns = map[string][]string{
	"gateway_accounts": {"account_id", "balance", "quota", "status", "created_at", "updated_at"},
	"gateway_orders": {
		"order_id", "account_id", "symbol", "side", "amount",
		"order_quote", "margin", "status", "created_at", "updated_at",
	},
	"gateway_closes": {
		"close_id", "order_id", "account_id", "symbol", "amount",
		"close_quote", "balance_change", "source", "created_at",
	},
}

func viewColumns(t *testing.T, db *DB, name string) []string {
	t.Helper()
	rows, err := db.pool.Query(context.Background(), `
		SELECT column_name FROM information_schema.columns
		 WHERE table_schema = 'public' AND table_name = $1
		 ORDER BY ordinal_position`, name)
	require.NoError(t, err)
	defer rows.Close()

	var got []string
	for rows.Next() {
		var c string
		require.NoError(t, rows.Scan(&c))
		got = append(got, c)
	}
	require.NoError(t, rows.Err())
	return got
}

func TestGatewayViewsAreThePublishedReadContract(t *testing.T) {
	db := testDB(t)

	for name, want := range gatewayColumns {
		// security_invoker = false is what makes the grant possible at all: the
		// gateway role has SELECT on the view and none on the table, so an invoker
		// view — the PostgreSQL 17 default — answers permission denied for every
		// query the gateway makes. It lives in reloptions, unquoted and folded to
		// lowercase like every other identifier.
		var opts []string
		require.NoError(t, db.pool.QueryRow(context.Background(), `
			SELECT COALESCE(reloptions, '{}') FROM pg_class WHERE relname = $1 AND relkind = 'v'`,
			name).Scan(&opts), name)
		require.Contains(t, opts, "security_invoker=false",
			"%s must run as its owner, or the read-only role cannot read it", name)

		got := viewColumns(t, db, name)
		require.Equal(t, want, got,
			"%s is a contract in the same sense an HTTP response body is: column names and "+
				"order are what the gateway reads, and adding a column is safe but this is not", name)
		require.NotContains(t, got, "user_id",
			"%s must not expose the owner: the gateway owns the user↔account binding, and a "+
				"second copy of that fact here would be a second source of truth", name)
	}

	// A second start must not drift the views: schema.sql is applied on every boot,
	// and CREATE OR REPLACE is what keeps them honest against the tables.
	reopened, err := Open(context.Background(), testDatabaseURL(t), 4)
	require.NoError(t, err)
	t.Cleanup(reopened.Close)
	for name, want := range gatewayColumns {
		require.Equal(t, want, viewColumns(t, reopened, name), name)
	}
}

func TestGatewayViewsShowWhatTheGatewayRenders(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	account, user, order, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()

	_, err := db.ApplyAccount(ctx, []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	_, err = db.ApplyPlace(ctx, []model.Item{placeItem(account, order, "EURUSD", "BUY", 100, "1.08512")})
	require.NoError(t, err)

	// A gateway close: the widened closes.source CHECK has to accept it, and a
	// rejected value here would fail at the database rather than at the parser.
	_, err = db.ApplyClose(ctx, []model.Item{closeItem(account, order, closeID, wire.SourceGatewayUser)},
		fixedQuote("1.10000", "1.09990"))
	require.NoError(t, err)

	var (
		orderID, accountID   pgtype.UUID
		symbol, side, status string
		amount               int64
		orderQuote, margin   wire.Money
		createdAt, updatedAt int64
	)
	require.NoError(t, db.pool.QueryRow(ctx, `
		SELECT order_id, account_id, symbol, side, amount, order_quote, margin, status,
		       created_at, updated_at
		FROM gateway_orders WHERE order_id = $1`, pguuid.To(order)).
		Scan(&orderID, &accountID, &symbol, &side, &amount, &orderQuote, &margin,
			&status, &createdAt, &updatedAt))
	require.Equal(t, order, pguuid.MustFrom(orderID))
	require.Equal(t, account, pguuid.MustFrom(accountID))
	require.Equal(t, "EURUSD", symbol)
	require.Equal(t, "BUY", side)
	require.Equal(t, int64(100), amount)
	require.Equal(t, "CLOSED", status,
		"the view reports the table's status untranslated: the gateway lowercases at its own edge")
	require.True(t, orderQuote.Equal(decimal.RequireFromString("1.08512")))
	require.True(t, margin.Equal(decimal.RequireFromString("10.8512")),
		"the margin the gateway shows as used is the margin that was locked")
	require.Positive(t, createdAt)
	require.Positive(t, updatedAt, "a closed order has an updated_at the gateway can render")

	var (
		gotCloseID, closeOrderID  pgtype.UUID
		source                    string
		closeQuote, balanceChange wire.Money
		closeCreatedAt            int64
	)
	require.NoError(t, db.pool.QueryRow(ctx, `
		SELECT close_id, order_id, close_quote, balance_change, source, created_at
		FROM gateway_closes WHERE order_id = $1`, pguuid.To(order)).
		Scan(&gotCloseID, &closeOrderID, &closeQuote, &balanceChange, &source, &closeCreatedAt))
	require.Equal(t, closeID, pguuid.MustFrom(gotCloseID))
	require.Equal(t, order, pguuid.MustFrom(closeOrderID))
	require.Equal(t, wire.SourceGatewayUser, source)
	require.True(t, closeQuote.Equal(decimal.RequireFromString("1.10000")))
	require.True(t, balanceChange.Equal(decimal.RequireFromString("1.488")))

	// The join the gateway's GET /orders makes: one LEFT JOIN on order_id, so an
	// open order survives with a NULL close.
	var closes int
	require.NoError(t, db.pool.QueryRow(ctx, `
		SELECT count(*) FROM gateway_orders o LEFT JOIN gateway_closes c ON c.order_id = o.order_id
		 WHERE o.account_id = $1`, pguuid.To(account)).Scan(&closes))
	require.Equal(t, 1, closes)

	// Money state, and it survives the account being deleted: the gateway lists a
	// DELETED account's history, so the view must keep showing it.
	var (
		balance, quota wire.Money
		acctStatus     string
	)
	require.NoError(t, db.pool.QueryRow(ctx,
		`SELECT balance, quota, status FROM gateway_accounts WHERE account_id = $1`, pguuid.To(account)).
		Scan(&balance, &quota, &acctStatus))
	require.True(t, balance.Equal(decimal.RequireFromString("1001.488")))
	require.True(t, quota.Equal(balance), "nothing is locked once the position is closed")
	require.Equal(t, "ACTIVE", acctStatus)

	_, err = db.ApplyAccount(ctx, []model.Item{deleteItem(account)})
	require.NoError(t, err)
	require.NoError(t, db.pool.QueryRow(ctx,
		`SELECT status FROM gateway_accounts WHERE account_id = $1`, pguuid.To(account)).Scan(&acctStatus))
	require.Equal(t, "DELETED", acctStatus)

	_, err = db.pool.Exec(ctx, `DELETE FROM closes WHERE order_id = $1`, pguuid.To(order))
	require.NoError(t, err)
	_, err = db.pool.Exec(ctx, `DELETE FROM orders WHERE order_id = $1`, pguuid.To(order))
	require.NoError(t, err)
	_, err = db.pool.Exec(ctx, `DELETE FROM accounts WHERE account_id = $1`, pguuid.To(account))
	require.NoError(t, err)
}

// TestGatewayRoleSeesViewsAndNothingElse is the grant in scripts/readonly-role.sql
// exercised for real: a role with SELECT on the three views, and no other
// privilege, can read the views and cannot reach the ledger underneath. That is
// only possible because the views run as their owner, so this is the test that
// catches someone "tidying up" the security_invoker clause.
//
// It creates and drops its own role, which needs the test database's role to be
// able to assume one: the compose stack's fxts is a superuser.
func TestGatewayRoleSeesViewsAndNothingElse(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()

	// Generated, not typed: a role name is an SQL identifier, and this is the only
	// place a name enters a statement without a parameter. The whole id, because the
	// first eight characters of a UUIDv7 are its timestamp — two runs in the same
	// millisecond would otherwise collide.
	role := "fxts_gateway_view_test_" + strings.ReplaceAll(uuid.NewV7().String(), "-", "_")

	// Dropping needs the grant gone first: PostgreSQL refuses to drop a role that
	// still holds privileges, and cleanup that ignores that error leaks a role.
	t.Cleanup(func() {
		cleanup := context.Background()
		_, _ = db.pool.Exec(cleanup, fmt.Sprintf(
			"REVOKE SELECT ON gateway_accounts, gateway_orders, gateway_closes FROM %s", role))
		if _, err := db.pool.Exec(cleanup, "DROP ROLE IF EXISTS "+role); err != nil {
			t.Errorf("drop test role %s: %v", role, err)
		}
	})

	_, err := db.pool.Exec(ctx, "CREATE ROLE "+role+" NOLOGIN CONNECTION LIMIT 2")
	require.NoError(t, err, "the test database role must be able to create a role to assume")

	_, err = db.pool.Exec(ctx, fmt.Sprintf(
		"GRANT SELECT ON gateway_accounts, gateway_orders, gateway_closes TO %s", role))
	require.NoError(t, err)

	conn, err := db.pool.Acquire(ctx)
	require.NoError(t, err)
	// Reset before release, or the connection goes back to the pool still assuming
	// the test role and the next query in the suite runs as it.
	defer func() {
		_, _ = conn.Exec(context.Background(), "RESET ROLE")
		conn.Release()
	}()

	_, err = conn.Exec(ctx, "SET ROLE "+role)
	require.NoError(t, err, "the test role must be able to assume %s", role)

	for _, view := range []string{"gateway_accounts", "gateway_orders", "gateway_closes"} {
		var n int
		require.NoError(t, conn.QueryRow(ctx, "SELECT count(*) FROM "+view).Scan(&n),
			"a role with SELECT on %s must be able to read it — the view runs as its owner", view)
	}

	// The whole point of the arrangement: the tables stay out of reach, so a bug in
	// the gateway cannot read or change ledger state the read contract never gave it.
	for _, table := range []string{"accounts", "orders", "closes", "balance_movements"} {
		_, err := conn.Exec(ctx, "SELECT count(*) FROM "+table)
		require.Error(t, err, "%s must not be readable through the view grant", table)
		require.Contains(t, err.Error(), "permission denied", table)

		_, err = conn.Exec(ctx, "DELETE FROM "+table)
		require.Error(t, err, "%s must not be writable by the gateway", table)
		require.Contains(t, err.Error(), "permission denied", table)
	}
}

// --- recv_at and commit_at -----------------------------------------------------

// The timing pair's two ends: recv_at is the instant this process read the message,
// commit_at the instant the transaction that wrote the row committed. They pair with
// created_at, which is the envelope's timestamp, so one row answers three questions —
// when the producer sent it, when we read it, and when it became durable.
func TestAPlacedOrderCarriesWhenItWasReadAndWhenItCommitted(t *testing.T) {
	db := testDB(t)
	account, order, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	read := time.Now()
	start := time.Now()
	out, err := db.ApplyPlace(context.Background(), []model.Item{
		readAt(placeItem(account, order, "BTCUSD", "BUY", 1, "100"), read),
	})
	end := time.Now()
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, out[0].Status)

	recv, commit := orderTimes(t, db, order)
	require.NotNil(t, recv)
	require.NotNil(t, commit)
	require.Equal(t, read.UnixNano(), *recv, "recv_at is the receive instant, not a clock read in the writer")

	require.GreaterOrEqual(t, *commit, start.UnixNano(), "commit_at is taken during this call")
	require.LessOrEqual(t, *commit, end.UnixNano(), "commit_at is taken during this call")
	require.GreaterOrEqual(t, *commit, *recv, "a row is committed after it is read")

	var updated int64
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT updated_at FROM orders WHERE order_id = $1`, pguuid.To(order)).Scan(&updated))
	require.GreaterOrEqual(t, *commit, updated,
		"the stamp is taken after the commit returned, so it cannot precede the row's own write time")
}

func TestACloseCarriesItsOwnTimingPair(t *testing.T) {
	db := testDB(t)
	account, order, closeID, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []model.Item{placeItem(account, order, "BTCUSD", "BUY", 1, "100")})
	require.NoError(t, err)

	read := time.Now()
	out, err := db.ApplyClose(context.Background(), []model.Item{
		readAt(closeItem(account, order, closeID, wire.SourceUser), read),
	}, fixedQuote("120", "110"))
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, out[0].Status)

	recv, commit := closeTimes(t, db, closeID)
	require.NotNil(t, recv)
	require.NotNil(t, commit)
	require.Equal(t, read.UnixNano(), *recv)
	require.GreaterOrEqual(t, *commit, *recv)

	// A stamp belongs to the row its command created. This transaction also flipped
	// the order to CLOSED, and that update does not restamp the order: the order's
	// pair says when the order arrived and became durable, the close's says when the
	// close did.
	orderRecv, orderCommit := orderTimes(t, db, order)
	require.NotNil(t, orderRecv)
	require.NotNil(t, orderCommit)
	require.LessOrEqual(t, *orderCommit, *recv, "the order was durable before the close was read")
}

// A command whose row already exists wrote nothing, so it earned nothing: the timing
// on the row stays the timing of the command that actually wrote it.
func TestAReplayedCommandLeavesTheOriginalTimingOnTheRow(t *testing.T) {
	db := testDB(t)
	account, order, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	out, err := db.ApplyPlace(context.Background(), []model.Item{
		readAt(placeItem(account, order, "BTCUSD", "BUY", 1, "100"), time.Now())})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, out[0].Status)

	wantRecv, wantCommit := orderTimes(t, db, order)
	require.NotNil(t, wantRecv)
	require.NotNil(t, wantCommit)

	// The same command redelivered: echoed by the batch, then named by ApplyOne.
	_, err = db.ApplyPlace(context.Background(), []model.Item{
		readAt(placeItem(account, order, "BTCUSD", "BUY", 1, "100"), time.Now())})
	require.NoError(t, err)

	one, err := db.ApplyOne(context.Background(),
		readAt(placeItem(account, order, "BTCUSD", "BUY", 1, "100"), time.Now()), fixedQuote("120", "110"))
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, one.Status)

	recv, commit := orderTimes(t, db, order)
	require.Equal(t, *wantRecv, *recv, "a replay wrote no row, so it reports no new receive time")
	require.Equal(t, *wantCommit, *commit, "a replay committed no write, so it reports no new commit")
}

func TestAReplayedCloseLeavesTheOriginalTimingOnTheRow(t *testing.T) {
	db := testDB(t)
	account, order, closeID, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)
	_, err = db.ApplyPlace(context.Background(), []model.Item{placeItem(account, order, "BTCUSD", "BUY", 1, "100")})
	require.NoError(t, err)

	_, err = db.ApplyClose(context.Background(), []model.Item{
		readAt(closeItem(account, order, closeID, wire.SourceUser), time.Now()),
	}, fixedQuote("120", "110"))
	require.NoError(t, err)

	wantRecv, wantCommit := closeTimes(t, db, closeID)
	require.NotNil(t, wantRecv)
	require.NotNil(t, wantCommit)

	_, err = db.ApplyClose(context.Background(), []model.Item{
		readAt(closeItem(account, order, closeID, wire.SourceUser), time.Now()),
	}, fixedQuote("120", "110"))
	require.NoError(t, err)

	recv, commit := closeTimes(t, db, closeID)
	require.Equal(t, *wantRecv, *recv)
	require.Equal(t, *wantCommit, *commit)
}

// A zero receive time is not a clock reading, so it must not become a timestamp: the
// difference between a missing measurement and a wrong one is the whole reason both
// columns are nullable.
func TestACommandWithNoReceiveTimeWritesNoRecvAt(t *testing.T) {
	db := testDB(t)
	account, order, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	out, err := db.ApplyPlace(context.Background(),
		[]model.Item{unread(placeItem(account, order, "BTCUSD", "BUY", 1, "100"))})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, out[0].Status)

	recv, commit := orderTimes(t, db, order)
	require.Nil(t, recv, "an unobserved receive time is NULL, not the Unix epoch and not a clock read")
	require.NotNil(t, commit, "the commit really happened, so it is still recorded")
}

// The stamp runs after the commit, so it cannot ride the caller's deadline: a commit
// that succeeded is recorded even once the flush that made it has been cancelled,
// because the row is durable and leaving its commit_at empty would misreport a write
// that happened. A stamp for a row that does not exist is a no-op, not a lost stamp.
func TestTheCommitStampOutlivesTheFlushThatEarnedIt(t *testing.T) {
	db := testDB(t)
	account, missing, order, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	_, err := db.ApplyAccount(context.Background(), []model.Item{createItem(account, user, "1000")})
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	db.stampCommitted(ctx, stampRows(commitAtOrders, []uuid.UUID{missing}))
	require.Zero(t, testutil.ToFloat64(metrics.CommitStampFailures),
		"a stamp on a cancelled flush still runs, on its own window, so nothing is lost")

	out, err := db.ApplyPlace(context.Background(), []model.Item{placeItem(account, order, "BTCUSD", "BUY", 1, "100")})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, out[0].Status)

	_, before := orderTimes(t, db, order)
	require.NotNil(t, before)

	stamped, cancel2 := context.WithCancel(context.Background())
	cancel2()
	db.stampCommitted(stamped, stampRows(commitAtOrders, []uuid.UUID{order}))

	_, after := orderTimes(t, db, order)
	require.NotNil(t, after)
	require.Greater(t, *after, *before,
		"the stamp used its own window rather than the cancelled flush's, so a real commit is still recorded")
}

// What the columns are, and what deliberately is not there: accounts holds state
// several commands move, so a single pair of stamps on it would describe whichever
// command happened last — which is what updated_at already says.
func TestTheTimingColumnsExistOnOrdersAndClosesOnly(t *testing.T) {
	db := testDB(t)

	ctx := context.Background()
	for _, table := range []string{"orders", "closes"} {
		for _, column := range []string{"recv_at", "commit_at"} {
			var nullable string
			require.NoError(t, db.pool.QueryRow(ctx, `
				SELECT is_nullable FROM information_schema.columns
				 WHERE table_schema = 'public' AND table_name = $1 AND column_name = $2`,
				table, column).Scan(&nullable), "%s.%s must exist", table, column)
			require.Equal(t, "YES", nullable,
				"%s.%s is nullable: a row written before these columns existed, or committed and then crashed before its stamp, has no honest value", table, column)
		}
	}

	for _, column := range []string{"recv_at", "commit_at"} {
		var n int
		require.NoError(t, db.pool.QueryRow(ctx, `
			SELECT count(*) FROM information_schema.columns
			 WHERE table_schema = 'public' AND table_name = 'accounts' AND column_name = $1`,
			column).Scan(&n))
		require.Zero(t, n, "accounts carries no %s: an account row outlives the command that touched it last", column)
	}
}

// The views are the read contract fxts_gateway and fxts_risk are built against, and
// they list their columns deliberately. A new table column must not leak into them.
func TestTheTimingColumnsAreNotPartOfTheReadContract(t *testing.T) {
	db := testDB(t)
	for view, want := range gatewayColumns {
		require.Equal(t, want, viewColumns(t, db, view), view)
	}
}
