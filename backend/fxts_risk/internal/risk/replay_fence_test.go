package risk

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"testing/synctest"
	"uuid"

	"fxts_risk/internal/repo"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
	"github.com/stretchr/testify/require"
)

func balanceNotice(id uuid.UUID, balance int) broker.Message {
	return broker.Message{Value: []byte(fmt.Sprintf(
		`{"command_id":%q,"command_type":"UPDATE_BALANCE","account_id":%q,"timestamp":1,"status":"OK","data":{"account_id":%q,"balance_after":"%d","quota_after":"0"}}`,
		uuid.NewV7().String(), id.String(), id.String(), balance))}
}

func TestPreviouslyUnseenWithdrawalAfterBootstrapCannotLiquidateFundedAccount(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)
	_, err := h.quotePass(h.quote("EURUSD", "1.10", "1.09"))
	require.NoError(t, err)
	require.Empty(t, h.closes())

	// The database already includes the later deposit. This process has never
	// seen the withdrawal ID, so an in-memory command cache cannot fence it.
	old := balanceNotice(acctA, 10)
	committed, err := h.tradePass(old, old)
	require.NoError(t, err)
	require.True(t, committed)
	require.Empty(t, h.closes(), "a retained notification is not the current balance")
	require.Equal(t, "1000", h.view.AccountOrNil(acctA).Balance.String())

	// A real new movement is not suppressed just because its payload resembles
	// the old one. Trading has now actually committed the smaller balance.
	h.db.snap.Accounts[0].Balance = wire.FromInt(10)
	h.db.snap.Accounts[0].Quota = wire.FromInt(-1090)
	committed, err = h.tradePass(balanceNotice(acctA, 10))
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, h.closes(), 1)
}

func TestFailedRefreshHoldsOnlyAffectedAccountUntilTruthIsReadable(t *testing.T) {
	a, b := breachedSnapshot(acctA, order1), breachedSnapshot(acctB, order2)
	a.Accounts = append(a.Accounts, b.Accounts...)
	a.Orders = append(a.Orders, b.Orders...)
	h := newHarness(t, a)
	h.view.Replace(h.db.snap)
	event := balanceNotice(acctA, 10000)
	h.db.err = errors.New("database unavailable")
	committed, err := h.tradePass(event)
	require.ErrorIs(t, err, h.db.err)
	require.False(t, committed)

	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1)
	require.Equal(t, acctB.String(), h.closes()[0].Payload.AccountID)
	h.db.err = nil
	committed, err = h.tradePass(event)
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, h.closes(), 2)
	require.Equal(t, acctA.String(), h.closes()[1].Payload.AccountID)
}

type stalledAccounts struct {
	*fakeDB
	ids    chan []uuid.UUID
	resume chan struct{}
}

func (db *stalledAccounts) SnapshotAccounts(ctx context.Context, ids []uuid.UUID) (repo.Snapshot, error) {
	db.ids <- ids
	select {
	case <-db.resume:
		return db.fakeDB.SnapshotAccounts(ctx, ids)
	case <-ctx.Done():
		return repo.Snapshot{}, ctx.Err()
	}
}

func TestCoalescedTradeReadDoesNotStallQuotesOrAllowAnOlderFullRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, b := breachedSnapshot(acctA, order1), breachedSnapshot(acctB, order2)
		a.Accounts = append(a.Accounts, b.Accounts...)
		a.Orders = append(a.Orders, b.Orders...)
		h := newHarness(t, a)
		h.view.Replace(h.db.snap)
		h.db.snap.Accounts[0].Balance = wire.FromInt(2000)
		h.db.snap.Accounts[0].Quota = wire.FromInt(900)
		db := &stalledAccounts{h.db, make(chan []uuid.UUID, 1), make(chan struct{})}
		h.engine.db = db
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var commits int
		answers := make(chan error, 2)
		for range 2 {
			go func() {
				answers <- h.engine.TradeHandler(ctx, broker.Job{Msgs: []broker.Message{balanceNotice(acctA, 10)},
					Commit: func() error { commits++; return nil }})
			}()
		}
		synctest.Wait() // both jobs queued before the owner starts
		done := make(chan error, 1)
		go func() { done <- h.engine.Run(ctx) }()
		require.Equal(t, []uuid.UUID{acctA}, <-db.ids)
		h.engine.TriggerReconcile()
		synctest.Wait()
		require.Zero(t, db.calls, "a full read must not race past the pending scoped read")
		require.Zero(t, commits)
		err := h.engine.QuoteHandler(ctx, broker.Job{Msgs: []broker.Message{h.quote("EURUSD", "1.055", "1.0549")}, Commit: func() error { return nil }})
		require.NoError(t, err)
		require.Len(t, h.closes(), 1)
		require.Equal(t, acctB.String(), h.closes()[0].Payload.AccountID)
		close(db.resume)
		require.NoError(t, <-answers)
		require.NoError(t, <-answers)
		synctest.Wait()
		require.Equal(t, 2, commits)
		require.Equal(t, 1, db.calls, "the deferred full reconcile still finishes")
		require.Empty(t, db.ids, "both jobs requested one account in one read")
		require.Len(t, h.closes(), 1)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
	})
}

func TestShutdownReleasesPendingTradeReadWithoutCommitting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := newHarness(t, breachedSnapshot(acctA, order1))
		db := &stalledAccounts{h.db, make(chan []uuid.UUID, 1), make(chan struct{})}
		h.engine.db = db
		ctx, cancel := context.WithCancel(t.Context())
		done, trade := make(chan error, 1), make(chan error, 1)
		var committed bool
		go func() { done <- h.engine.Run(ctx) }()
		go func() {
			trade <- h.engine.TradeHandler(ctx, broker.Job{Msgs: []broker.Message{balanceNotice(acctA, 10)},
				Commit: func() error { committed = true; return nil }})
		}()
		<-db.ids
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)
		require.ErrorIs(t, <-trade, context.Canceled)
		synctest.Wait()
		require.False(t, committed)
	})
}

func TestAcknowledgementFailureIsReturnedToTheRequestThatFailed(t *testing.T) {
	h := newHarness(t, repo.Snapshot{})
	failed := errors.New("acknowledgement refused")
	r1 := &request{job: broker.Job{Commit: func() error { return failed }}, done: make(chan error, 1)}
	r2 := &request{job: broker.Job{Commit: func() error { return nil }}, done: make(chan error, 1)}
	h.engine.commit([]*request{r1, r2}, nil)
	require.ErrorIs(t, <-r1.done, failed)
	require.NoError(t, <-r2.done)
}
