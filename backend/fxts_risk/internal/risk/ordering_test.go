package risk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"fxts_risk/internal/repo"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"github.com/stretchr/testify/require"
)

func TestQueuedQuoteReturnsWhenContextCancelled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, repo.Snapshot{})
		ctx, cancel := context.WithCancel(context.Background())
		res := make(chan error, 1)
		go func() { res <- h.engine.QuoteHandler(ctx, broker.Job{}) }()
		req := <-h.engine.quoteReqs // accepted, but no pass can finish
		defer func() { req.done <- nil }()
		cancel()
		synctest.Wait()
		select {
		case err := <-res:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Error("handler still waiting for an engine that has stopped")
		}
	})
}

func TestTradeRedeliveryRetriesUnpublishedClose(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1, order2))
	h.view.Replace(h.db.snap)
	_, err := h.quotePass(h.quote("EURUSD", "1.11", "1.10"))
	require.NoError(t, err)
	require.Empty(t, h.closes())
	event := h.okClose(uuid.NewV7().String(), acctA.String(), order1.String(), "EURUSD", "-700")
	h.db.snap.Orders = h.db.snap.Orders[1:]
	h.db.snap.Accounts[0].Balance = wire.FromInt(300)
	h.db.snap.Accounts[0].Quota = wire.FromInt(-800)
	h.prod.err = errors.New("not sent")
	committed, err := h.tradePass(event)
	require.Error(t, err)
	require.False(t, committed)
	pending, ok := h.view.PendingFor(order2)
	require.True(t, ok)
	h.prod.err = nil
	committed, err = h.tradePass(event)
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, h.closes(), 1, "redelivery must publish before committing")
	require.Equal(t, pending.CloseID.String(), h.closes()[0].Payload.CloseID)
	require.Equal(t, "300", h.view.AccountOrNil(acctA).Balance.String())
}

type pausedRead struct {
	starts  chan struct{}
	release chan struct{}
	result  repo.Snapshot
	scoped  repo.Snapshot
}

func (db *pausedRead) SnapshotAccounts(context.Context, []uuid.UUID) (repo.Snapshot, error) {
	return db.scoped, nil
}

func TestSuccessReplayCannotUndoAnInterveningBalanceMovement(t *testing.T) {
	h := newHarness(t, repo.Snapshot{})
	x, y := uuid.NewV7(), uuid.NewV7()
	event := func(cmd uuid.UUID, stamp, balance int, status string) broker.Message {
		return broker.Message{Value: []byte(fmt.Sprintf(
			`{"command_id":%q,"command_type":"UPDATE_BALANCE","account_id":%q,"timestamp":%d,"status":%q,"data":{"account_id":%q,"balance_after":"%d","quota_after":"%d"}}`,
			cmd.String(), acctA.String(), stamp, status, acctA.String(), balance, balance))}
	}
	// A reported failure isn't a movement. Once a success actually updates the
	// book, a freshly timestamped copy of its receipt isn't a new movement either.
	h.db.snap.Accounts = []repo.AccountRow{{AccountID: acctA, Balance: wire.FromInt(10), Quota: wire.FromInt(10)}}
	_, err := h.tradePass(event(x, 1, 0, "FAILED"), event(x, 2, 10, "OK"))
	require.NoError(t, err)
	require.Equal(t, "10", h.view.AccountOrNil(acctA).Balance.String())
	h.db.snap.Accounts[0].Balance, h.db.snap.Accounts[0].Quota = wire.FromInt(100), wire.FromInt(100)
	_, err = h.tradePass(event(y, 3, 100, "OK"), event(x, 4, 10, "OK"))
	require.NoError(t, err)
	require.Equal(t, "100", h.view.AccountOrNil(acctA).Balance.String())
}

func (db *pausedRead) Snapshot(ctx context.Context) (repo.Snapshot, error) {
	db.starts <- struct{}{}
	select {
	case <-db.release:
		return db.result, nil
	case <-ctx.Done():
		return repo.Snapshot{}, ctx.Err()
	}
}

func TestReconcileProtectsNewerEventAndRefreshesOtherAccounts(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)
	snap := h.db.snap
	snap.Accounts = append(snap.Accounts, repo.AccountRow{AccountID: acctB, Balance: wire.FromInt(20), Quota: wire.FromInt(20), Status: "ACTIVE"})
	newer := breachedSnapshot(acctA, order1)
	newer.Accounts[0].Balance, newer.Accounts[0].Quota = wire.FromInt(2000), wire.FromInt(900)
	read := &pausedRead{starts: make(chan struct{}, 1), release: make(chan struct{}), result: snap, scoped: newer}
	h.engine.db = read
	h.engine.requestSnapshot(t.Context())
	<-read.starts
	deposit := broker.Message{Value: []byte(fmt.Sprintf(
		`{"command_id":%q,"command_type":"UPDATE_BALANCE","account_id":%q,"timestamp":1,"status":"OK","data":{"account_id":%q,"balance_after":"2000","quota_after":"900"}}`,
		uuid.NewV7().String(), acctA.String(), acctA.String()))}
	_, err := h.tradePass(deposit)
	require.NoError(t, err)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Empty(t, h.closes())
	close(read.release)
	h.engine.applySnapshot(t.Context(), <-h.engine.snapshots)
	require.Empty(t, h.closes(), "installing the older account row would close a healthy position")
	require.Equal(t, "2000", h.view.AccountOrNil(acctA).Balance.String())
	require.NotNil(t, h.view.AccountOrNil(acctB), "other accounts must not starve under trading activity")
	h.clock.advance(100 * time.Millisecond)
	_, err = h.quotePass(h.quote("EURUSD", "0.94", "0.93"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1, "a protected position remains indexed for future price changes")
}

func TestReconcilesNeverOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, repo.Snapshot{})
		read := &pausedRead{starts: make(chan struct{}, 3), release: make(chan struct{})}
		h.engine.db = read
		h.engine.requestSnapshot(t.Context())
		<-read.starts
		h.engine.requestSnapshot(t.Context())
		synctest.Wait()
		select {
		case <-read.starts:
			t.Error("second reconcile started while first was still in flight")
		default:
		}
		close(read.release)
		h.engine.applySnapshot(t.Context(), <-h.engine.snapshots)
		require.Len(t, h.engine.trigger, 1, "the trigger during the read schedules one fresh follow-up")
		synctest.Wait()
	})
}

func TestMetricsCanObserveWhileOwnerChangesBook(t *testing.T) {
	h := newHarness(t, repo.Snapshot{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 100; i++ {
			h.engine.ObserveMetrics(h.clock.now())
		}
	}()
	for i := 0; i < 100; i++ {
		h.view.AddAccount(acctA, wire.FromInt(10), wire.FromInt(10), "ACTIVE")
		h.view.Claim(acctA, order1, h.clock.now())
		h.view.Release(order1)
		h.view.ForgetAccount(acctA)
	}
	<-done
}
func TestRefusedPlaceDuringReadDoesNotHideAuthoritativeAccount(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.engine.requestSnapshot(t.Context())
	rejected := broker.Message{Value: []byte(fmt.Sprintf(`{"command_id":%q,"command_type":"PLACE_ORDER","account_id":%q,"timestamp":1,"status":"REJECTED","error_code":"INSUFFICIENT_QUOTA"}`, uuid.NewV7().String(), acctA.String()))}
	_, err := h.tradePass(rejected)
	require.NoError(t, err)
	h.engine.applySnapshot(t.Context(), <-h.engine.snapshots)
	require.NotNil(t, h.view.AccountOrNil(acctA), "a refusal isn't a book update and must not hide a real position")
}
func TestDroppedIncomingQuoteReturnsUncommittedFailure(t *testing.T) {
	h := newHarness(t, repo.Snapshot{})
	h.engine.quoteReqs = make(chan *request)
	err := h.engine.QuoteHandler(t.Context(), broker.Job{Commit: func() error { t.Fatal("dropped quote was committed"); return nil }})
	require.ErrorIs(t, err, errDropped)
}
