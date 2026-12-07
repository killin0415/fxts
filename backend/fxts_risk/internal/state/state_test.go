package state

import (
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/repo"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

var (
	acct1  = uuid.MustParse("019e0000-0000-7000-8000-000000000001")
	acct2  = uuid.MustParse("019e0000-0000-7000-8000-000000000002")
	orderA = uuid.MustParse("019e0000-0000-7000-8000-0000000000a1")
	orderB = uuid.MustParse("019e0000-0000-7000-8000-0000000000a2")
)

func money(s string) decimal.Decimal { return decimal.RequireFromString(s) }

func snapshot(accounts ...repo.AccountRow) repo.Snapshot {
	return repo.Snapshot{Accounts: accounts}
}

func position(accountID, orderID uuid.UUID, symbol, side string, amount int64, quote, margin decimal.Decimal) repo.OrderRow {
	return repo.OrderRow{
		OrderID: orderID, AccountID: accountID, Symbol: symbol, Side: side,
		Amount: amount, Quote: quote, Margin: margin,
	}
}

// A snapshot is truth: it installs Known balances, positions and the symbol index
// the engine uses to decide which accounts a price could have moved.
func TestReplaceInstallsTheBook(t *testing.T) {
	v := New()
	drift := v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{
			{AccountID: acct1, Balance: money("1650"), Quota: money("450"), Status: "ACTIVE"},
			{AccountID: acct2, Balance: money("200"), Quota: money("200"), Status: "DELETED"},
		},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("550")),
			position(acct1, orderB, "GBPUSD", wire.SideSell, 5000, money("1.3"), money("650")),
		},
	})
	require.Empty(t, drift, "quota 450 is balance 1650 minus margin 1200")

	require.Equal(t, 2, v.Count())
	a, ok := v.Account(acct1)
	require.True(t, ok)
	require.True(t, a.Known)
	require.Len(t, a.Positions, 2)
	require.Equal(t, "1200.0000000000", a.UsedMargin().StringFixed(10))

	// Deleted accounts stay watched: a deleted account still holds margin and
	// still has positions trading can close.
	d, ok := v.Account(acct2)
	require.True(t, ok, "a DELETED account is not exempt from a stop-out")
	require.Equal(t, "DELETED", d.Status)
	require.Zero(t, d.UsedMargin())

	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1)
	require.Len(t, v.ForSymbols([]string{"EURUSD", "GBPUSD"}), 1, "one account holds both, and is decided once")
	require.Empty(t, v.ForSymbols([]string{"USDJPY"}), "a symbol nobody holds decides nobody")
	require.Empty(t, v.ForSymbols(nil))
}

// quota = balance − Σ margin is an invariant the engine checks rather than uses: a
// mismatch says trading's derived column disagrees with its rows, which is trading's
// business to notice. It is reported in account order so a drift log is stable.
func TestReplaceReportsDriftWithoutRepairingIt(t *testing.T) {
	v := New()
	drift := v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{
			{AccountID: acct2, Balance: money("100"), Quota: money("100"), Status: "ACTIVE"},
			// quota says 900 where balance minus the locked margin says 450.
			{AccountID: acct1, Balance: money("1000"), Quota: money("900"), Status: "ACTIVE"},
		},
		Orders: []repo.OrderRow{position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("550"))},
	})
	require.Len(t, drift, 1, "the account with nothing open satisfies the invariant")
	require.Equal(t, acct1, drift[0].Account, "sorted by account_id")
	require.Equal(t, "450.0000000000", drift[0].Expected.StringFixed(10))
	require.Equal(t, "900.0000000000", drift[0].Actual.StringFixed(10))

	// Drift is not a decision: Margin Level is Equity over Used Margin, and quota
	// is in neither, so a wrong quota cannot liquidate anything.
	a, _ := v.Account(acct1)
	require.Equal(t, "1000", a.Balance.String(), "the balance is untouched by the mismatch")
}

// Rows the database no longer has leave the view, and a claim survives only when
// its order is still open: the database has no column for what the engine is
// waiting on, so clearing claims on every reconcile would re-ask for the same close
// forever.
func TestReplaceRemovesGoneRowsAndKeepsLiveClaims(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("1000"), Quota: money("0"), Status: "ACTIVE"}},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
			position(acct1, orderB, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
		},
	})
	v.Claim(acct1, orderA, time.Now())
	v.Claim(acct1, orderB, time.Now())
	require.Equal(t, 2, v.PendingCount())

	// orderB is gone, and acct2 appeared.
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{
			{AccountID: acct1, Balance: money("1000"), Quota: money("500"), Status: "ACTIVE"},
			{AccountID: acct2, Balance: money("10"), Quota: money("10"), Status: "ACTIVE"},
		},
		Orders: []repo.OrderRow{position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500"))},
	})

	require.Equal(t, 2, v.Count())
	a, _ := v.Account(acct1)
	require.Len(t, a.Positions, 1)
	require.Contains(t, a.Positions, orderA)
	require.NotContains(t, a.Positions, orderB)

	require.Equal(t, 1, v.PendingCount(), "a claim on a still-open order survives the reconcile")
	_, ok := v.PendingFor(orderA)
	require.True(t, ok)
	_, ok = v.PendingFor(orderB)
	require.False(t, ok, "nothing to close, so nothing to wait on")

	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1)
}

// A position whose account is not in the snapshot cannot be decided: there is no
// Balance to add its PnL to. Keeping it would hold something nobody can price, so
// it is dropped rather than carried as Unknown.
func TestReplaceDropsAnOrphanOrder(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("1000"), Quota: money("1000"), Status: "ACTIVE"}},
		Orders:   []repo.OrderRow{position(acct2, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500"))},
	})
	require.Equal(t, 1, v.Count())
	require.Empty(t, v.ForSymbols([]string{"EURUSD"}), "the index carries no account that cannot be decided")
}

// An account learned from a place has positions and no balance. It is watched from
// the moment it holds something, and stays Unknown until a balance arrives:
// deciding a stop-out against an assumed zero would close a freshly provisioned
// account on its first tick.
func TestAddPositionCreatesAnUnknownAccount(t *testing.T) {
	v := New()
	v.AddPosition(acct1, Position{
		OrderID: orderA, Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
		Quote: money("1.1"), Margin: money("550"),
	})

	a, ok := v.Account(acct1)
	require.True(t, ok, "an account that holds something is watched immediately")
	require.False(t, a.Known)
	balance, known := a.BalanceOrZero()
	require.False(t, known)
	require.True(t, balance.IsZero(), "the zero here is a placeholder, not a balance")

	require.Equal(t, "550.0000000000", a.UsedMargin().StringFixed(10))
	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1)

	v.AddAccount(acct1, money("1000"), money("450"), "")
	a, _ = v.Account(acct1)
	require.True(t, a.Known, "an account event turns an Unknown account back into a decidable one")
	require.Equal(t, "1000", a.Balance.String())
	require.Len(t, a.Positions, 1, "upgrading does not discard what it holds")

	// A second place for the same order_id replaces the row rather than adding a
	// position, so a redelivered event cannot double the book.
	v.AddPosition(acct1, Position{
		OrderID: orderA, Symbol: "EURUSD", Side: wire.SideBuy, Amount: 20000,
		Quote: money("1.2"), Margin: money("1100"),
	})
	a, _ = v.Account(acct1)
	require.Len(t, a.Positions, 1)
	require.Equal(t, int64(20000), a.Positions[orderA].Amount)
}

// An OK close event removes the position and credits the delta the event carried,
// releases the claim, and clears the symbol index when the last position for that
// symbol went with it.
func TestClosePositionCreditsTheDeltaAndReleasesTheClaim(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("1000"), Quota: money("0"), Status: "ACTIVE"}},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
			position(acct1, orderB, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
		},
	})
	v.Claim(acct1, orderA, time.Now())

	v.ClosePosition(acct1, orderA, money("-500"))
	a, _ := v.Account(acct1)
	require.Equal(t, "500.0000000000", a.Balance.StringFixed(10), "a loss is debited, not ignored")
	require.Len(t, a.Positions, 1)
	require.Zero(t, v.PendingCount())
	require.True(t, a.Quota.IsZero(), "quota is unknown until the next reconcile re-reads it")
	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1, "the other position still holds the symbol")

	v.ClosePosition(acct1, orderB, money("500"))
	require.Equal(t, "1000.0000000000", a.Balance.StringFixed(10), "a win is credited by the delta, not by a post-state")
	require.Empty(t, v.ForSymbols([]string{"EURUSD"}), "the index entry goes with the last position")
}

// A close for something the view does not have is a no-op rather than a phantom
// account: an event for an order this process never saw must not invent a position
// to credit, and must not move a balance it cannot explain.
func TestClosePositionForAnUnknownOrderChangesNothing(t *testing.T) {
	v := New()
	v.Replace(snapshot(repo.AccountRow{AccountID: acct1, Balance: money("1000"), Quota: money("1000"), Status: "ACTIVE"}))

	v.ClosePosition(acct1, orderA, money("500"))
	a, _ := v.Account(acct1)
	require.Equal(t, "1000", a.Balance.String())
	require.Empty(t, a.Positions)

	v.ClosePosition(acct2, orderA, money("500"))
	require.Equal(t, 1, v.Count(), "an event for an unseen account does not create one")
}

// An Unknown account's delta is dropped rather than guessed: crediting an account
// whose balance this process has never read would invent a balance out of a delta.
func TestClosePositionOnAnUnknownAccountDoesNotCredit(t *testing.T) {
	v := New()
	v.AddPosition(acct1, Position{
		OrderID: orderA, Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
		Quote: money("1.1"), Margin: money("550"),
	})
	v.ClosePosition(acct1, orderA, money("500"))

	a, _ := v.Account(acct1)
	require.False(t, a.Known, "a delta is not a balance")
	require.Empty(t, a.Positions, "the position still went, because trading says it is closed")
	require.Zero(t, v.PendingCount())
}

// ORDER_NOT_OPEN and ORDER_CONFLICT mean trading's answer is truth about that
// order. Keeping the row would mean deciding a stop-out against something that is
// already gone, and asking for it again forever.
func TestDropPositionForgetsTheOrderAndTheClaim(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("1000"), Quota: money("500"), Status: "ACTIVE"}},
		Orders:   []repo.OrderRow{position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500"))},
	})
	v.Claim(acct1, orderA, time.Now())

	v.DropPosition(acct1, orderA)
	a, _ := v.Account(acct1)
	require.Empty(t, a.Positions)
	require.Zero(t, v.PendingCount())
	require.Empty(t, v.ForSymbols([]string{"EURUSD"}))
	require.Equal(t, "1000", a.Balance.String(), "a refusal moves no money")
	require.True(t, a.Known, "the account stays watched")
}

// The index is how a price batch finds the accounts it could have moved, so
// releasing one of two positions on the same symbol must leave the account indexed
// for that symbol. Losing the entry would stop deciding a breaching account until
// the next reconcile, and nothing would say so.
func TestUnindexKeepsASymbolAnAccountStillHolds(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("1000"), Quota: money("0"), Status: "ACTIVE"}},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
			position(acct1, orderB, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
		},
	})

	v.DropPosition(acct1, orderA)
	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1, "the surviving position is still priced by EURUSD")

	v.DropPosition(acct1, orderB)
	require.Empty(t, v.ForSymbols([]string{"EURUSD"}))
	require.Equal(t, 1, v.Count(), "the account stays watched, holding nothing")
}

// A DELETE_ACCOUNT OK event means the account and everything it held is gone.
func TestForgetAccountTakesItsPositionsAndClaims(t *testing.T) {
	v := New()
	v.Replace(repo.Snapshot{
		Accounts: []repo.AccountRow{
			{AccountID: acct1, Balance: money("1000"), Quota: money("500"), Status: "DELETED"},
			{AccountID: acct2, Balance: money("10"), Quota: money("10"), Status: "ACTIVE"},
		},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "EURUSD", wire.SideBuy, 10000, money("1.1"), money("500")),
			position(acct2, orderB, "EURUSD", wire.SideBuy, 1000, money("1.1"), money("110")),
		},
	})
	v.Claim(acct1, orderA, time.Now())

	v.ForgetAccount(acct1)
	require.Equal(t, 1, v.Count())
	_, ok := v.Account(acct1)
	require.False(t, ok)
	require.Zero(t, v.PendingCount(), "a close asked for on an account that is gone is not waited on")
	require.Len(t, v.ForSymbols([]string{"EURUSD"}), 1, "the other account still holds the symbol")

	v.ForgetAccount(acct2)
	require.Zero(t, v.Count())
	require.Empty(t, v.ForSymbols([]string{"EURUSD"}))

	v.ForgetAccount(acct1) // forgetting twice is the same as forgetting once
	require.Zero(t, v.Count())
}

// A claim is per order_id, and one order can only ever be closed once: the second
// claim on the same order reports the first rather than starting a second close.
func TestClaimIsOnePerOrder(t *testing.T) {
	v := New()
	at := time.Now()

	first := v.Claim(acct1, orderA, at)
	require.Equal(t, acct1, first.AccountID)
	require.Equal(t, orderA, first.OrderID)
	require.NotEqual(t, uuid.Nil(), first.CloseID)
	require.Equal(t, at, first.Since)
	require.Zero(t, first.Attempts)

	again := v.Claim(acct1, orderA, at.Add(time.Hour))
	require.Equal(t, first, again, "the same close_id, so trading sees a replay rather than a second close")
	require.Equal(t, 1, v.PendingCount())

	v.Release(orderA)
	_, ok := v.PendingFor(orderA)
	require.False(t, ok)
	released := v.Claim(acct1, orderA, at)
	require.NotEqual(t, first.CloseID, released.CloseID, "a released order is asked for with a fresh close_id")
}

// UsedMargin is what a Margin Level divides by, so an empty account has no Level at
// all rather than a Level of infinity.
func TestUsedMarginOverAnEmptyAccount(t *testing.T) {
	v := New()
	v.Replace(snapshot(repo.AccountRow{AccountID: acct1, Balance: money("1000"), Quota: money("1000"), Status: "ACTIVE"}))

	a, _ := v.Account(acct1)
	require.True(t, a.UsedMargin().IsZero(), "nothing to divide by, so no Level rather than an infinite one")
	balance, known := a.BalanceOrZero()
	require.True(t, known)
	require.Equal(t, "1000", balance.String())
	require.Len(t, v.Accounts(), 1)
}

// Accounts is sorted by id so a tick's log and metrics read the same order run to
// run, which is what makes a comparison between two passes readable.
func TestAccountsAreSortedByID(t *testing.T) {
	v := New()
	v.Replace(snapshot(
		repo.AccountRow{AccountID: acct2, Balance: money("1"), Quota: money("1"), Status: "ACTIVE"},
		repo.AccountRow{AccountID: acct1, Balance: money("2"), Quota: money("2"), Status: "ACTIVE"},
	))
	got := v.Accounts()
	require.Len(t, got, 2)
	require.Equal(t, acct1, got[0].ID, "ascending by account_id")
	require.Equal(t, acct2, got[1].ID)
}

func TestScopedRowsReplaceOnlyRequestedAccountsAndClaims(t *testing.T) {
	v := New()
	gone, untouched, created := uuid.NewV7(), acct2, uuid.NewV7()
	oldOrder, otherOrder, orphan := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	full := repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1}, {AccountID: untouched}, {AccountID: gone}},
		Orders: []repo.OrderRow{
			position(acct1, orderA, "GBPUSD", wire.SideBuy, 1, money("1"), money("10")),
			position(acct1, orderB, "EURUSD", wire.SideBuy, 1, money("1"), money("20")),
			position(gone, oldOrder, "USDJPY", wire.SideBuy, 1, money("1"), money("30")),
			position(untouched, otherOrder, "EURUSD", wire.SideBuy, 1, money("1"), money("40")),
		},
	}
	v.Replace(full)
	stable := v.Claim(acct1, orderA, time.Now())
	stable.Attempts = 2
	for _, o := range []uuid.UUID{orderB, orphan} {
		v.Claim(acct1, o, time.Now())
	}
	v.Claim(gone, oldOrder, time.Now())
	otherClaim := v.Claim(untouched, otherOrder, time.Now())
	otherBook := v.AccountOrNil(untouched)
	snap := repo.Snapshot{
		Accounts: []repo.AccountRow{{AccountID: acct1, Balance: money("100"), Quota: money("82")}, {AccountID: created, Balance: money("10"), Quota: money("10")}, {AccountID: untouched, Balance: money("999")}},
		Orders:   []repo.OrderRow{position(acct1, orderA, "AUDUSD", wire.SideBuy, 1, money("1"), money("20"))},
	}
	drift := v.ReplaceAccounts(snap, []uuid.UUID{acct1, gone, acct1, created})
	require.Len(t, drift, 1)
	require.Equal(t, acct1, drift[0].Account)
	require.Equal(t, "80", drift[0].Expected.String())
	require.Equal(t, "100", v.AccountOrNil(acct1).Balance.String())
	require.NotNil(t, v.AccountOrNil(created))
	require.Nil(t, v.AccountOrNil(gone))
	require.Same(t, otherBook, v.AccountOrNil(untouched))
	require.Len(t, v.AccountOrNil(acct1).Positions, 1)
	require.ElementsMatch(t, []*Account{v.AccountOrNil(acct1)}, v.ForSymbols([]string{"AUDUSD"}))
	require.ElementsMatch(t, []*Account{otherBook}, v.ForSymbols([]string{"EURUSD"}))
	require.Empty(t, v.ForSymbols([]string{"GBPUSD", "USDJPY"}))
	p, ok := v.PendingFor(orderA)
	require.True(t, ok)
	require.Same(t, stable, p)
	require.Equal(t, 2, p.Attempts)
	p, ok = v.PendingFor(otherOrder)
	require.True(t, ok)
	require.Same(t, otherClaim, p)
	require.Equal(t, 2, v.PendingCount())
	v.ReplaceAccounts(repo.Snapshot{}, nil)
	require.Equal(t, 3, v.Count())
	require.Equal(t, 2, v.PendingCount())
}
