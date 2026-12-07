package repo

import (
	"context"
	"testing"
	"time"
	"uuid"

	"fxts_trading/internal/model"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"github.com/stretchr/testify/require"
)

func TestBalanceMovementReceipt(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a, b, u := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	first := updateItem(a, "25")
	first.UserID = u
	later := updateItem(a, "25")
	later.UserID = u
	batch, err := d.ApplyAccount(ctx, []model.Item{createItem(a, u, "100"), createItem(b, u, "100"), first, first, later})
	require.NoError(t, err)
	require.Equal(t, "125", batch[2].Data.(wire.AccountData).BalanceAfter.String())
	require.Equal(t, batch[2].Data, batch[3].Data)
	require.Equal(t, "150", batch[4].Data.(wire.AccountData).BalanceAfter.String())
	replay, err := d.ApplyOne(ctx, first, nil)
	require.NoError(t, err)
	require.Equal(t, batch[2].Data, replay.Data)
	for _, edit := range []func(*model.Item){
		func(i *model.Item) { i.Account = b }, func(i *model.Item) { i.UserID = uuid.NewV7() },
		func(i *model.Item) { i.Delta = wire.FromInt(26) }, func(i *model.Item) { i.Command.Source = wire.SourceRiskEngine },
		func(i *model.Item) { i.Command.Timestamp++ },
	} {
		conflict := first
		edit(&conflict)
		_, err := d.ApplyAccount(ctx, []model.Item{conflict})
		require.ErrorIs(t, err, model.ErrRollback)
		refusal, err := d.ApplyOne(ctx, conflict, nil)
		require.NoError(t, err)
		require.Equal(t, wire.CodeValidation, refusal.Code)
	}
	require.Equal(t, "150", d.snapshot(t, a).Balance.String())
	require.Equal(t, "100", d.snapshot(t, b).Balance.String())
	deleted, err := d.ApplyOne(ctx, deleteItem(a), nil)
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, deleted.Status)
	replay, err = d.ApplyOne(ctx, first, nil)
	require.NoError(t, err)
	require.Equal(t, batch[2].Data, replay.Data)
}

func TestBalanceMovementRollbackAndConcurrentReplay(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a := uuid.NewV7()
	_, err := d.ApplyAccount(ctx, []model.Item{createItem(a, uuid.NewV7(), "10")})
	require.NoError(t, err)
	first := updateItem(a, "-2")
	_, err = d.ApplyAccount(ctx, []model.Item{first, updateItem(uuid.NewV7(), "1")})
	require.ErrorIs(t, err, model.ErrRollback)
	require.Equal(t, "10", d.snapshot(t, a).Balance.String())
	type result struct {
		o   model.Outcome
		err error
	}
	out := make(chan result, 8)
	start := make(chan struct{})
	for n := range 8 {
		go func() {
			<-start
			if n%2 == 0 {
				o, e := d.ApplyOne(ctx, first, nil)
				out <- result{o, e}
				return
			}
			batch, e := d.ApplyAccount(ctx, []model.Item{first})
			var o model.Outcome
			if len(batch) > 0 {
				o = batch[0]
			}
			out <- result{o, e}
		}()
	}
	close(start)
	for range 8 {
		r := <-out
		require.NoError(t, r.err)
		require.Equal(t, wire.StatusOK, r.o.Status)
		require.Equal(t, "8", r.o.Data.(wire.AccountData).QuotaAfter.String())
	}
	require.Equal(t, "8", d.snapshot(t, a).Balance.String())
}

func TestCreateReplayWithOriginalTimestamp(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	item := createItem(uuid.NewV7(), uuid.NewV7(), "1")
	batch, err := d.ApplyAccount(ctx, []model.Item{item, item})
	require.NoError(t, err)
	require.False(t, batch[0].Data.(wire.AccountData).Duplicate)
	require.True(t, batch[1].Data.(wire.AccountData).Duplicate)
	again, err := d.ApplyOne(ctx, item, nil)
	require.NoError(t, err)
	require.True(t, again.Data.(wire.AccountData).Duplicate)
}

func TestReserveAndReleaseAtStoredPrecision(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	for _, single := range []bool{false, true} {
		a := uuid.NewV7()
		order := uuid.NewV7()
		_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "1"), nil)
		require.NoError(t, err)
		it := placeItem(a, order, "EURUSD", "BUY", 1, "1.0000000005")
		if single {
			o, e := d.ApplyOne(ctx, it, nil)
			require.NoError(t, e)
			require.Equal(t, wire.StatusOK, o.Status)
		} else {
			o, e := d.ApplyPlace(ctx, []model.Item{it})
			require.NoError(t, e)
			require.Equal(t, wire.StatusOK, o[0].Status)
		}
		assertQuotaInvariant(t, d, a)
		close, err := d.ApplyOne(ctx, closeItem(a, order, uuid.NewV7(), wire.SourceUser), fixedQuote("1.0000000005", "1"))
		require.NoError(t, err)
		require.Equal(t, wire.StatusOK, close.Status)
		assertQuotaInvariant(t, d, a)
	}
}

func TestPlaceEchoBeforeNewMarginGuard(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a := uuid.NewV7()
	_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "1"), nil)
	require.NoError(t, err)
	it := placeItem(a, uuid.NewV7(), "EURUSD", "BUY", 10, "1")
	first, err := d.ApplyOne(ctx, it, nil)
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, first.Status)
	it.Price = wire.FromInt(2)
	it.Margin = wire.FromInt(2)
	replay, err := d.ApplyOne(ctx, it, nil)
	require.NoError(t, err)
	require.Equal(t, first.Data, replay.Data)
}

func TestEngineReplaysPlacedOrderWithoutCurrentQuote(t *testing.T) {
	d := testDB(t)
	a, o := uuid.NewV7(), uuid.NewV7()
	ctx := context.Background()
	_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "100"), nil)
	require.NoError(t, err)
	_, err = d.ApplyOne(ctx, placeItem(a, o, "EURUSD", "BUY", 10, "1"), nil)
	require.NoError(t, err)
	h := startEngine(t, d, 2, nil) // cold quote cache
	h.send(t, msgPlace(t, a, o, "EURUSD", "BUY", 10), msgPlace(t, a, uuid.NewV7(), "EURUSD", "BUY", 10))
	events := h.prod.await(t, 2)
	require.Equal(t, wire.StatusOK, events[0].Status)
	require.Equal(t, "1.0000000000", eventData(t, events[0])["order_quote"])
	require.Equal(t, string(wire.CodeNoQuote), events[1].ErrorCode)
}

func TestFlatCloseUsesTheSamePrecisionAsStoredOpenQuote(t *testing.T) {
	d := testDB(t)
	a, o := uuid.NewV7(), uuid.NewV7()
	h := startEngine(t, d, 1, nil)
	seedPrices(t, h.quotes, "EURUSD", "1", "1.00000000004")
	h.send(t, msgCreate(t, a, uuid.NewV7(), "1000"))
	h.prod.await(t, 1)
	h.send(t, msgPlace(t, a, o, "EURUSD", "BUY", 100))
	h.prod.await(t, 2)
	h.send(t, msgClose(t, a, o, uuid.NewV7(), wire.SourceUser))
	events := h.prod.await(t, 3)
	require.Equal(t, wire.StatusOK, events[2].Status)
	require.Equal(t, "0.0000000000", eventData(t, events[2])["balance_change"])
	require.Equal(t, "1000", d.snapshot(t, a).Quota.String())
}

func TestQuoteBelowLedgerPrecisionIsRejectedWithoutTouchingMoney(t *testing.T) {
	d := testDB(t)
	a, o := uuid.NewV7(), uuid.NewV7()
	_, err := d.ApplyOne(context.Background(), createItem(a, uuid.NewV7(), "10"), nil)
	require.NoError(t, err)
	_, err = d.ApplyOne(context.Background(), placeItem(a, o, "EURUSD", "BUY", 1, "1"), nil)
	require.NoError(t, err)
	h := startEngine(t, d, 1, nil)
	seedPrices(t, h.quotes, "EURUSD", "0.00000000001", "0.00000000001")
	h.send(t, msgClose(t, a, o, uuid.NewV7(), wire.SourceUser), msgPlace(t, a, uuid.NewV7(), "EURUSD", "BUY", 1000))
	events := h.prod.await(t, 2)
	for _, ev := range events {
		require.Equal(t, string(wire.CodeValidation), ev.ErrorCode)
	}
	require.Equal(t, 1, d.snapshot(t, a).Open)
	assertQuotaInvariant(t, d, a)
}

func TestUnpricedPlaceDoesNotSuppressPricedRetryInSameBatch(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a := uuid.NewV7()
	_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "10"), nil)
	require.NoError(t, err)
	good := placeItem(a, uuid.NewV7(), "EURUSD", "BUY", 10, "1")
	bad := good
	r := wire.Rejectf(wire.CodeNoQuote, "cold cache")
	bad.PriceReject = &r
	results, err := d.ApplyPlace(ctx, []model.Item{bad, good, bad})
	require.NoError(t, err)
	require.Equal(t, []wire.Status{wire.StatusRejected, wire.StatusOK, wire.StatusOK}, statuses(results))
	require.Equal(t, results[1].Data, results[2].Data)
	require.Equal(t, "9", d.snapshot(t, a).Quota.String())
}

func TestDuplicateCloseNeedsOnlyTheWinnersQuote(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a, o := uuid.NewV7(), uuid.NewV7()
	_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "10"), nil)
	require.NoError(t, err)
	_, err = d.ApplyOne(ctx, placeItem(a, o, "EURUSD", "BUY", 1, "1"), nil)
	require.NoError(t, err)
	close := closeItem(a, o, uuid.NewV7(), wire.SourceUser)
	lookups := 0
	results, err := d.ApplyClose(ctx, []model.Item{close, close}, func(s string, t time.Time) (wire.Quote, error) {
		lookups++
		if lookups > 1 {
			return wire.Quote{}, wire.Rejectf(wire.CodeQuoteStale, "feed stopped")
		}
		return fixedQuote("1", "1")(s, t)
	})
	require.NoError(t, err)
	require.Equal(t, []wire.Status{wire.StatusOK, wire.StatusOK}, statuses(results))
	require.Equal(t, 1, lookups)
}

func TestDeleteWaitsForInFlightPlaceBeforeCheckingOpenOrders(t *testing.T) {
	d := testDB(t)
	ctx := context.Background()
	a := uuid.NewV7()
	_, err := d.ApplyOne(ctx, createItem(a, uuid.NewV7(), "10"), nil)
	require.NoError(t, err)
	place, err := d.pool.Begin(ctx)
	require.NoError(t, err)
	defer place.Rollback(ctx)
	var pid int32
	require.NoError(t, place.QueryRow(ctx, "SELECT pg_backend_pid()").Scan(&pid))
	orders, _, err := d.placeTx(ctx, place, []model.Item{placeItem(a, uuid.NewV7(), "EURUSD", "BUY", 1, "1")})
	require.NoError(t, err)
	require.Equal(t, wire.StatusOK, orders[0].Status)
	type result struct {
		o   model.Outcome
		err error
	}
	done := make(chan result, 1)
	go func() { o, e := d.ApplyOne(ctx, deleteItem(a), nil); done <- result{o, e} }()
	// Observe an actual lock wait rather than sleeping and hoping the delete
	// took its statement snapshot before the placement committed.
	require.Eventually(t, func() bool {
		var waits bool
		err := d.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1::integer = ANY(pg_blocking_pids(pid)))`, pid).Scan(&waits)
		return err == nil && waits
	}, 3*time.Second, 5*time.Millisecond)
	require.NoError(t, place.Commit(ctx))
	r := <-done
	require.NoError(t, r.err)
	require.Equal(t, wire.CodeAccountHasOrders, r.o.Code)
	s := d.snapshot(t, a)
	require.Equal(t, "ACTIVE", s.Status)
	require.Equal(t, 1, s.Open)
}
