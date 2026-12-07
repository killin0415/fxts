package exec

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/stretchr/testify/require"

	"fxts_trading/internal/metrics"
	"fxts_trading/internal/model"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// The engine is tested against an Applier that records calls rather than a
// database: what the engine decides — how it splits a batch, when it drains, when
// it acknowledges — is independent of Postgres, and a fake makes those decisions
// assertable instead of merely observable.
//
// What only Postgres can decide — the guards, the idempotent replay, two workers
// racing one account — lives in repo_integration_test.go.

type applyCall struct {
	kind  string
	items []model.Item
}

type fakeApplier struct {
	mu sync.Mutex

	calls []applyCall
	// batchErr is returned for every batch call, which is how a drain is triggered
	// without a database.
	batchErr error
	// infraLeft fails that many batch calls as an infrastructure error before the
	// batch succeeds. The error has to be one IsInfra recognizes — a bare
	// errors.New is not infrastructure to this engine, and retrying it would be
	// wrong.
	infraLeft int
	// oneErr is returned by every drain call. It models a database that stays
	// unreachable: the drain must not pretend a command succeeded.
	oneErr error
	// oneCodes answers the drain with a business refusal for a given order id.
	oneCodes map[uuid.UUID]wire.Code
	// delay makes every batch attempt take that long, which is how a shutdown
	// budget gets exhausted without a database that is really slow.
	delay    time.Duration
	oneCalls int
	drained  []uuid.UUID
}

func (f *fakeApplier) ApplyPlace(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
	return f.batch(ctx, items)
}

func (f *fakeApplier) ApplyClose(ctx context.Context, items []model.Item, at model.QuoteAt) ([]model.Outcome, error) {
	return f.batch(ctx, items)
}

func (f *fakeApplier) ApplyAccount(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
	return f.batch(ctx, items)
}

func (f *fakeApplier) ApplyOne(ctx context.Context, it model.Item, at model.QuoteAt) (model.Outcome, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.oneCalls++
	f.drained = append(f.drained, it.OrderID)
	if f.oneErr != nil {
		return model.Outcome{}, f.oneErr
	}
	if code, ok := f.oneCodes[it.OrderID]; ok {
		return model.Rejected(it, wire.Rejectf(code, "refused by the drain")), nil
	}
	return model.OK(it, nil), nil
}

func (f *fakeApplier) batch(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
	f.mu.Lock()
	f.calls = append(f.calls, applyCall{kind: f.kindFor(items), items: items})
	if f.delay > 0 {
		f.mu.Unlock()
		// The attempt is recorded before the wait: a transaction that ran out of
		// its deadline still happened, and the engine's retry count is what the
		// assertions are about.
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		f.mu.Lock()
	}
	defer f.mu.Unlock()
	if f.infraLeft > 0 {
		f.infraLeft--
		return nil, fmt.Errorf("connection reset by peer: %w", io.EOF)
	}
	if f.batchErr != nil {
		return nil, f.batchErr
	}
	out := make([]model.Outcome, 0, len(items))
	for _, it := range items {
		if it.PriceReject != nil {
			out = append(out, model.Rejected(it, *it.PriceReject))
			continue
		}
		out = append(out, model.OK(it, nil))
	}
	return out, nil
}

// kindFor names a call by what the batch was supposed to be, so an assertion can
// read the sequence of transactions as ["place", "close", "account"].
func (f *fakeApplier) kindFor(items []model.Item) string {
	if len(items) == 0 {
		return "empty"
	}
	switch items[0].Kind {
	case model.KindPlace:
		return "place"
	case model.KindClose:
		return "close"
	default:
		return "account"
	}
}

func (f *fakeApplier) snapshot() []applyCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]applyCall, len(f.calls))
	copy(out, f.calls)
	return out
}

func (f *fakeApplier) drainedCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.oneCalls
}

func (f *fakeApplier) drainedIDs() []uuid.UUID {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]uuid.UUID, len(f.drained))
	copy(out, f.drained)
	return out
}

type fakeProducer struct {
	mu     sync.Mutex
	tb     *testing.T
	events []wire.Event
	dlq    []broker.Message
	err    error
}

func (p *fakeProducer) Produce(ctx context.Context, msgs []broker.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.err != nil {
		return p.err
	}
	for _, m := range msgs {
		if m.Topic == "fx.trades" {
			var ev wire.Event
			require.NoError(p.tb, json.Unmarshal(m.Value, &ev))
			p.events = append(p.events, ev)
		} else {
			p.dlq = append(p.dlq, m)
		}
	}
	return nil
}

func (p *fakeProducer) Close() error { return nil }

func (p *fakeProducer) got() []wire.Event {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]wire.Event, len(p.events))
	copy(out, p.events)
	return out
}

func (p *fakeProducer) dead() []broker.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]broker.Message, len(p.dlq))
	copy(out, p.dlq)
	return out
}

type harness struct {
	t       *testing.T
	engine  *Engine
	applier *fakeApplier
	prod    *fakeProducer
	quotes  *quote.Cache
	cancel  context.CancelFunc
	// stopped closes when Run returns; runErr is what it returned. Waiting on the
	// close rather than reading a value out of a channel is what lets both the test
	// body and the cleanup wait for the same goroutine.
	stopped chan struct{}
	runErr  error
}

func newHarness(t *testing.T, tune func(*Engine)) *harness {
	t.Helper()
	applier := &fakeApplier{oneCodes: map[uuid.UUID]wire.Code{}}
	prod := &fakeProducer{tb: t}
	quotes := quote.NewCache()
	seedQuote(t, quotes, "EURUSD", "1.08500", "1.08512", time.Now().UTC())

	e := Engine{
		Applier:        applier,
		Producer:       prod,
		Quotes:         quotes,
		Topic:          "fx.orders",
		Trades:         "fx.trades",
		MaxMsgs:        10,
		MaxAge:         20 * time.Millisecond,
		Retries:        3,
		TxTimeout:      time.Second,
		QuoteMaxAge:    time.Second,
		CmdMaxAge:      30 * time.Second,
		CmdMaxSkew:     5 * time.Second,
		ShutdownBudget: 500 * time.Millisecond,
	}
	if tune != nil {
		tune(&e)
	}
	engine := NewEngine(e)

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	h := &harness{t: t, engine: engine, applier: applier, prod: prod, quotes: quotes, cancel: cancel, stopped: stopped}
	go func() {
		err := engine.Run(ctx)
		h.runErr = err
		close(stopped)
	}()

	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(3 * time.Second):
			t.Error("engine did not stop")
		}
	})
	return h
}

// awaitEvents blocks until n status events have been produced. "Eventually" is the
// wrong word to test with here: the batch window is real, so the assertion has to
// wait for a flush rather than assume one already happened.
func (h *harness) awaitEvents(n int) []wire.Event {
	h.t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		events := h.prod.got()
		if len(events) >= n {
			return events
		}
		select {
		case <-deadline:
			h.t.Fatalf("wanted %d events, got %d", n, len(events))
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// byID puts events in the order their commands were sent, so an assertion about
// ordering is about ordering and not about map iteration.
// awaitCalls blocks until the applier has been asked n times. It is how a test
// catches a flush in progress: an attempt that has started is an attempt the
// engine is committed to.
func (h *harness) awaitCalls(n int) []applyCall {
	h.t.Helper()
	deadline := time.After(3 * time.Second)
	for {
		calls := h.applier.snapshot()
		if len(calls) >= n {
			return calls
		}
		select {
		case <-deadline:
			h.t.Fatalf("wanted %d apply calls, got %d", n, len(calls))
		case <-time.After(5 * time.Millisecond):
		}
	}
}

func (h *harness) byID(events []wire.Event, ids []uuid.UUID) []wire.Event {
	h.t.Helper()
	out := make([]wire.Event, 0, len(ids))
	for _, id := range ids {
		for _, ev := range events {
			if ev.CommandID == id {
				out = append(out, ev)
			}
		}
	}
	require.Len(h.t, out, len(ids), "every command must be answered exactly once")
	return out
}

func orderMsg(accountID, orderID uuid.UUID, symbol, side string, amount int64) broker.Message {
	raw, _ := json.Marshal(map[string]any{
		"user_id":    uuid.NewV7().String(),
		"account_id": accountID.String(),
		"order_id":   orderID.String(),
		"symbol":     symbol,
		"side":       side,
		"amount":     amount,
	})
	return commandMsg(wire.PlaceOrder, raw, accountID)
}

func closeMsg(accountID, orderID, closeID uuid.UUID, source string) broker.Message {
	raw, _ := json.Marshal(map[string]any{
		"user_id":    uuid.NewV7().String(),
		"account_id": accountID.String(),
		"close_id":   closeID.String(),
		"order_id":   orderID.String(),
	})
	return commandMsgWithSource(wire.CloseOrder, raw, accountID, source)
}

func createMsg(accountID, userID uuid.UUID, balance string) broker.Message {
	raw, _ := json.Marshal(map[string]any{
		"user_id":    userID.String(),
		"account_id": accountID.String(),
		"balance":    balance,
	})
	return commandMsg(wire.CreateAccount, raw, accountID)
}

func commandMsg(ct wire.CommandType, payload json.RawMessage, accountID uuid.UUID) broker.Message {
	return commandMsgWithSource(ct, payload, accountID, wire.SourceUser)
}

func commandMsgWithSource(ct wire.CommandType, payload json.RawMessage, accountID uuid.UUID, source string) broker.Message {
	raw, _ := json.Marshal(map[string]any{
		"command_id":   uuid.NewV7().String(),
		"command_type": string(ct),
		"source":       source,
		"timestamp":    time.Now().Add(-time.Millisecond).UnixNano(), // producer clock precedes hand-off
		"payload":      json.RawMessage(payload),
	})
	return broker.Message{
		Topic:       "fx.orders",
		Key:         accountID.String(),
		Value:       raw,
		PublishTime: time.Now(),
	}
}

// commandID reads the id out of an envelope the harness built, so tests can name
// the command they are asserting about.
func commandID(t *testing.T, m broker.Message) uuid.UUID {
	t.Helper()
	var w struct {
		CommandID string `json:"command_id"`
	}
	require.NoError(t, json.Unmarshal(m.Value, &w))
	return uuid.MustParse(w.CommandID)
}

func TestFlushSplitsPlacesThenClosesThenAccounts(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()
	orderID := uuid.NewV7()
	closeID := uuid.NewV7()
	newAccount := uuid.NewV7()

	job := broker.Job{
		Topic: "fx.orders",
		Msgs: []broker.Message{
			closeMsg(accountID, orderID, closeID, wire.SourceUser),
			orderMsg(accountID, orderID, "EURUSD", "BUY", 10),
			createMsg(newAccount, uuid.NewV7(), "500"),
		},
		Commit: func() error { return nil },
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))
	h.awaitEvents(3)

	calls := h.applier.snapshot()
	kinds := make([]string, 0, len(calls))
	for _, c := range calls {
		kinds = append(kinds, c.kind)
	}
	// A close whose order was placed in the same batch must be able to see that
	// order, so places commit first. Account commands touch neither an order nor
	// quota against a margin, so they go last, in their own transaction.
	require.Equal(t, []string{"place", "close", "account"}, kinds)
	require.Len(t, calls[0].items, 1)
	require.Equal(t, orderID, calls[0].items[0].OrderID)
	require.Equal(t, "EURUSD", calls[0].items[0].Symbol)
	require.Equal(t, "1.08512", calls[0].items[0].Price.StringFixed(5),
		"a BUY opens at the ask")
}

// The engine is the only place that knows when a message was read, so it is the only
// place that can put that instant on an Item: the applier writes it as the row's
// recv_at, which is a different reading from the envelope's timestamp and from the
// commit, and the three stay separate all the way to Postgres.
func TestAnItemCarriesTheInstantTheEngineReadIt(t *testing.T) {
	h := newHarness(t, nil)
	accountID, orderID := uuid.NewV7(), uuid.NewV7()

	msg := orderMsg(accountID, orderID, "EURUSD", "BUY", 10)
	require.NoError(t, h.engine.Handle(context.Background(), broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{msg},
		Commit: func() error { return nil },
	}))
	h.awaitEvents(1)

	it := h.applier.snapshot()[0].items[0]
	require.False(t, it.RecvAt.IsZero(), "the receive instant reaches the applier, so a row can record it")
	require.GreaterOrEqual(t, it.RecvAt.UnixNano(), msg.PublishTime.UnixNano(),
		"a command is read after it was produced")
	require.LessOrEqual(t, it.RecvAt.UnixNano(), time.Now().UnixNano())
	require.NotEqual(t, int64(it.Command.Timestamp), it.RecvAt.UnixNano(),
		"the envelope's timestamp is the producer's clock; recv_at is this process's")
}

// acks counts acknowledgements. A Commit callback runs on the engine's goroutine,
// so the count is shared across goroutines by design, not by accident.
type acks struct{ n atomic.Int64 }

func (a *acks) fn() error { a.n.Add(1); return nil }
func (a *acks) got() int  { return int(a.n.Load()) }

func TestCommitHappensAfterTheApply(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()

	var (
		acked      acks
		appliedAt  atomic.Int64
		eventsSeen atomic.Int64
	)
	job := broker.Job{
		Topic: "fx.orders",
		Msgs:  []broker.Message{orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)},
		Commit: func() error {
			appliedAt.Store(int64(len(h.applier.snapshot())))
			eventsSeen.Store(int64(len(h.prod.got())))
			return acked.fn()
		},
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))
	h.awaitEvents(1)

	require.Eventually(t, func() bool { return acked.got() == 1 }, 2*time.Second, 5*time.Millisecond)
	require.Equal(t, int64(1), appliedAt.Load(),
		"offsets must not be committed before the transaction ran")
	require.Equal(t, int64(1), eventsSeen.Load(),
		"a status event must be published before the offset is committed, or a crash answers nothing")
}

func TestRollbackDrainsEveryItemInArrivalOrder(t *testing.T) {
	h := newHarness(t, nil)
	h.applier.batchErr = model.ErrRollback

	accountID := uuid.NewV7()
	first, second := uuid.NewV7(), uuid.NewV7()
	h.applier.oneCodes[first] = wire.CodeInsufficientQuota

	place := orderMsg(accountID, first, "EURUSD", "BUY", 10)
	other := orderMsg(accountID, second, "EURUSD", "SELL", 10)
	ids := []uuid.UUID{commandID(t, place), commandID(t, other)}

	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{place, other},
		Commit: func() error { return nil },
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.byID(h.awaitEvents(2), ids)
	require.Equal(t, wire.StatusRejected, events[0].Status,
		"a drained batch keeps per-account order, so the refusal must be answered first")
	require.Equal(t, string(wire.CodeInsufficientQuota), events[0].ErrorCode)
	require.Equal(t, wire.StatusOK, events[1].Status)
	require.Equal(t, 2, h.applier.drainedCount())
	require.Len(t, h.applier.snapshot(), 1, "a guard rollback is not retried — retrying cannot change it")
	require.Equal(t, []uuid.UUID{first, second}, h.applier.drainedIDs(),
		"the drain replays in arrival order, not by account sort")
}

func TestBatchRetriesUntilItSucceeds(t *testing.T) {
	h := newHarness(t, nil)
	h.applier.infraLeft = 2 // two attempts fail, the third commits

	accountID := uuid.NewV7()
	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)
	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{msg},
		Commit: func() error { return nil },
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.awaitEvents(1)
	require.Equal(t, wire.StatusOK, events[0].Status,
		"a transaction that would succeed must not be reported as a failure because the batch was unlucky")
	require.Len(t, h.applier.snapshot(), 3)
	require.Zero(t, h.applier.drainedCount(), "a retry that succeeds never drains")
}

func TestInfrastructureFailureReportsFailedAfterRetries(t *testing.T) {
	h := newHarness(t, nil)
	h.applier.infraLeft = 3 // every batch attempt fails
	h.applier.oneErr = fmt.Errorf("connection refused: %w", io.EOF)

	accountID := uuid.NewV7()
	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)
	var acked acks
	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{msg},
		Commit: acked.fn,
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.awaitEvents(1)
	require.Equal(t, wire.StatusFailed, events[0].Status)
	require.Equal(t, string(wire.CodeInternal), events[0].ErrorCode)
	require.Len(t, h.applier.snapshot(), 3, "one attempt per retry")
	require.Equal(t, 3, h.applier.drainedCount(), "the drain retries too")

	// FAILED is still an answer, so the offset is committed: the command is
	// durable in neither place, and a broker that redelivered it forever would be
	// a partition that never moves.
	require.Eventually(t, func() bool { return acked.got() == 1 }, time.Second, 5*time.Millisecond)
}

func TestPoisonMessagesAreDeadLetteredAndAcked(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()

	unparseable := broker.Message{Topic: "fx.orders", Key: accountID.String(), Value: []byte("{not json")}
	unknown := broker.Message{Topic: "fx.orders", Key: accountID.String(), Value: []byte(
		`{"command_id":"` + uuid.NewV7().String() +
			`","command_type":"MELT_MARKET","source":"USER","timestamp":` +
			itoa(time.Now().UnixNano()) + `,"payload":{}}`)}

	var acked acks
	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{unparseable, unknown},
		Commit: acked.fn,
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	require.Equal(t, 1, acked.got(),
		"garbage must be acknowledged in the same call, or a partition stalls on it forever")
	dlq := h.prod.dead()
	require.Len(t, dlq, 2)
	require.Equal(t, "fx.orders.dlq", dlq[0].Topic)
	require.Equal(t, string(wire.CodeValidation), dlq[0].Headers["error_code"])
	require.Equal(t, string(wire.CodeUnknownCommand), dlq[1].Headers["error_code"])
	require.Empty(t, h.applier.snapshot(), "nothing unparseable reaches the database")
	require.Empty(t, h.prod.got(),
		"an unnameable command has no command_id to answer with, so nothing goes on fx.trades")
}

func TestStaleCommandIsRejectedNotDeadLettered(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()

	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 1)
	id := commandID(t, msg)
	// Re-stamp the envelope a minute old: the payload is fine, its age is not.
	msg.Value = reStamp(t, msg.Value, time.Now().Add(-time.Minute).UnixNano())

	var acked acks
	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg}, Commit: acked.fn}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.byID(h.awaitEvents(1), []uuid.UUID{id})
	require.Equal(t, wire.StatusRejected, events[0].Status)
	require.Equal(t, string(wire.CodeStaleCommand), events[0].ErrorCode)
	require.Empty(t, h.prod.dead(), "a command that is simply old is not poison")
	require.Equal(t, 1, acked.got())
	require.Empty(t, h.applier.snapshot())
}

func TestFutureTimestampIsRejected(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()

	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 1)
	id := commandID(t, msg)
	msg.Value = reStamp(t, msg.Value, time.Now().Add(time.Hour).UnixNano())

	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg},
		Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.byID(h.awaitEvents(1), []uuid.UUID{id})
	require.Equal(t, string(wire.CodeFutureTimestamp), events[0].ErrorCode,
		"a clock skew of an hour must not become a command that is simply young")
}

func TestForceCloseRequiresTheRiskEngine(t *testing.T) {
	h := newHarness(t, nil)
	accountID, orderID, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()

	msg := closeMsg(accountID, orderID, closeID, wire.SourceUser)
	msg.Value = withCommand(t, msg.Value, wire.ForceClose)
	id := commandID(t, msg)

	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg},
		Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.byID(h.awaitEvents(1), []uuid.UUID{id})
	require.Equal(t, wire.StatusRejected, events[0].Status)
	require.Equal(t, string(wire.CodeValidation), events[0].ErrorCode)
	require.Empty(t, h.applier.snapshot(),
		"an unauthorized close must not reach the database, where it would take a row lock")

	// The same command from the risk engine is a normal close.
	h2 := newHarness(t, nil)
	ok := closeMsg(accountID, orderID, closeID, wire.SourceRiskEngine)
	ok.Value = withCommand(t, ok.Value, wire.ForceClose)
	job = broker.Job{Topic: "fx.orders", Msgs: []broker.Message{ok},
		Commit: func() error { return nil }}
	require.NoError(t, h2.engine.Handle(context.Background(), job))
	h2.awaitEvents(1)
	require.Len(t, h2.applier.snapshot(), 1)
	require.Equal(t, "close", h2.applier.snapshot()[0].kind)
}

func TestPlaceWithoutAQuoteIsRefused(t *testing.T) {
	h := newHarness(t, nil)
	accountID := uuid.NewV7()

	msg := orderMsg(accountID, uuid.NewV7(), "KRMUSD", "BUY", 10)
	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg},
		Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.awaitEvents(1)
	require.Equal(t, string(wire.CodeNoQuote), events[0].ErrorCode)
	require.Len(t, h.applier.snapshot(), 1, "check the natural key before refusing a replay on a cold cache")
}

func TestStaleQuoteIsRefused(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.QuoteMaxAge = 20 * time.Millisecond })
	accountID := uuid.NewV7()

	// A price the cache has never seen, stamped a second ago: it is the newest
	// GBPUSD we hold, and it is still too old to trade against.
	seedQuote(t, h.quotes, "GBPUSD", "1.26000", "1.26012", time.Now().Add(-time.Second).UTC())

	msg := orderMsg(accountID, uuid.NewV7(), "GBPUSD", "BUY", 10)
	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg},
		Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.awaitEvents(1)
	require.Equal(t, string(wire.CodeQuoteStale), events[0].ErrorCode,
		"trading against a price nobody is quoting any more is worse than refusing")
	require.Len(t, h.applier.snapshot(), 1)
}

// counterValue reads one labelled counter out of the process registry — the same
// registry /metrics serves, so the test asserts on the number an operator would graph.
func counterValue(tb testing.TB, name, code string) float64 {
	tb.Helper()
	families, err := metrics.Registry.Gather()
	require.NoError(tb, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		for _, m := range f.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == "code" && l.GetValue() == code {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// fxts_trading_rejections_total is the primary signal (docs/adr/fxts_common/0007), so
// it has to count answers, not attempts. A close is priced at validation, again
// inside the transaction, and
// possibly a third time on the drain; counting each of those would report one refused
// command as several, which is exactly the difference between a queue that is refusing
// and one that is refusing twice.
func TestARefusedCommandIsCountedOnce(t *testing.T) {
	h := newHarness(t, nil)
	before := counterValue(t, "fxts_trading_rejections_total", string(wire.CodeNoQuote))

	var msgs []broker.Message
	for i := 0; i < 6; i++ {
		// KRMUSD is deliberately not in the cache: every command here is unpriceable.
		msgs = append(msgs, orderMsg(uuid.NewV7(), uuid.NewV7(), "KRMUSD", "BUY", 10))
	}
	job := broker.Job{Topic: "fx.orders", Msgs: msgs, Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	events := h.awaitEvents(len(msgs))
	refused := 0
	for _, ev := range events {
		if ev.Status == wire.StatusRejected {
			refused++
		}
	}
	require.Len(t, events, len(msgs), "one answer per command")
	require.Equal(t, len(msgs), refused, "every one of them refused for want of a price")

	delta := counterValue(t, "fxts_trading_rejections_total", string(wire.CodeNoQuote)) - before
	require.InDelta(t, float64(refused), delta, 0.5,
		"the counter must match the events actually published, not the lookups that failed")
}

func TestCloseIsPricedInsideTheApplyNotFromTheItem(t *testing.T) {
	h := newHarness(t, nil)
	accountID, orderID, closeID := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()

	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{closeMsg(accountID, orderID, closeID, wire.SourceUser)},
		Commit: func() error { return nil },
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))
	h.awaitEvents(1)

	calls := h.applier.snapshot()
	require.Equal(t, "close", calls[0].kind)
	it := calls[0].items[0]
	// The payload carried no symbol, no amount and no price: those come from the
	// order row the transaction reads. Whatever the engine leaves here is a hint,
	// never the answer.
	require.Empty(t, it.Symbol)
	require.Zero(t, it.Amount)
	require.True(t, it.Margin.IsZero())
	require.Equal(t, orderID, it.OrderID, "the order id is what the transaction locks on")
}

// The engine holds no account state at all, so a command's fate is decided where the
// money is: in the transaction. An in-memory copy of quota could only ever answer
// for a row it had not read since, and a wrong answer from memory is indistinguishable
// from a wrong answer from the database to whoever receives it.
func TestPlaceIsNotDecidedByAnythingTheEngineRemembers(t *testing.T) {
	h := newHarness(t, nil)

	msg := orderMsg(uuid.NewV7(), uuid.NewV7(), "EURUSD", "BUY", 10)
	job := broker.Job{Topic: "fx.orders", Msgs: []broker.Message{msg},
		Commit: func() error { return nil }}
	require.NoError(t, h.engine.Handle(context.Background(), job))
	events := h.awaitEvents(1)

	calls := h.applier.snapshot()
	require.Len(t, calls, 1, "an account this engine has never seen still reaches the database")
	require.Equal(t, "place", calls[0].kind)
	require.Equal(t, 1, len(calls[0].items))
	// Priced here, because the quote cache is the one state the engine owns; the
	// margin the guard is applied to is computed from it, and nothing else.
	require.True(t, calls[0].items[0].Margin.IsPositive())

	require.Equal(t, wire.StatusOK, events[0].Status)
}

func TestShutdownAnswersWhatWasAlreadyRead(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.MaxMsgs = 100; e.MaxAge = time.Hour })
	accountID := uuid.NewV7()

	var committed int
	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)
	id := commandID(t, msg)
	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{msg},
		Commit: func() error { committed++; return nil },
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))
	require.Empty(t, h.applier.snapshot(), "the batch is still waiting for a window that will not come")

	h.cancel()
	<-h.stopped
	require.ErrorIs(t, h.runErr, context.Canceled)
	require.Len(t, h.applier.snapshot(), 1,
		"a command already read must still be answered, not left for the next owner of the partition")
	require.Equal(t, 1, committed)

	events := h.byID(h.prod.got(), []uuid.UUID{id})
	require.Equal(t, wire.StatusOK, events[0].Status,
		"shutdown must not turn a command the database would have accepted into a failure")
}

func TestShutdownDoesNotAbortAnInFlightTransaction(t *testing.T) {
	h := newHarness(t, func(e *Engine) {
		e.MaxMsgs = 1
		e.MaxAge = time.Hour
		e.ShutdownBudget = time.Second
	})
	// Slow enough that cancellation lands while the transaction is open, fast
	// enough that the budget can still finish it.
	h.applier.delay = 40 * time.Millisecond

	accountID := uuid.NewV7()
	msg := orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)
	id := commandID(t, msg)
	var acked acks
	require.NoError(t, h.engine.Handle(context.Background(), broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{msg},
		Commit: acked.fn,
	}))

	h.awaitCalls(1)
	h.cancel()
	<-h.stopped

	require.ErrorIs(t, h.runErr, context.Canceled)
	require.Equal(t, 1, acked.got(),
		"a transaction that was in flight when the process stopped is allowed to commit")
	events := h.byID(h.prod.got(), []uuid.UUID{id})
	require.Equal(t, wire.StatusOK, events[0].Status,
		"shutdown must not turn a command the database would have accepted into a failure")
}

func TestShutdownLeavesUnfinishedWorkUnacknowledged(t *testing.T) {
	synctest.Test(t, checkShutdownWithFullQueue)
}

func checkShutdownWithFullQueue(t *testing.T) {
	h := newHarness(t, func(e *Engine) {
		e.MaxMsgs = 100
		e.MaxAge = time.Hour
		e.ShutdownBudget = 20 * time.Millisecond
	})
	// Every flush now takes longer than the whole budget, so nothing in it can be
	// made durable.
	h.applier.delay = 60 * time.Millisecond

	accountID := uuid.NewV7()
	id := uuid.NewV7()
	var acked acks
	commit := acked.fn

	require.NoError(t, h.engine.Handle(context.Background(), broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{orderMsg(accountID, id, "EURUSD", "BUY", 1)},
		Commit: commit,
	}))
	require.Empty(t, h.applier.snapshot(), "no batch window has opened yet")

	// A job larger than the queue blocks inside Handle: that is what a stalled
	// transaction looks like from the broker's side, and it is the backpressure this
	// design chooses over unbounded memory. The queue empties into batches as fast
	// as it fills, so "most of it is waiting" is the honest observation here.
	jobCtx, cancelJob := context.WithCancel(context.Background())
	go func() {
		_ = h.engine.Handle(jobCtx, broker.Job{
			Topic: "fx.orders", Msgs: manyOrders(accountID, 1200), Commit: commit,
		})
	}()
	require.Eventually(t, func() bool { return len(h.engine.queue) >= cap(h.engine.queue)/2 },
		3*time.Second, 5*time.Millisecond)
	cancelJob()

	h.cancel()
	<-h.stopped

	require.ErrorIs(t, h.runErr, context.Canceled)
	require.Zero(t, acked.got(),
		"only a job whose work is durable gets acknowledged; the rest goes to the next owner")
	require.NotEmpty(t, h.engine.queue,
		"queued work is left for the partition's next owner rather than applied under an expired deadline")

	// The commands we could not finish are answered with the worst news we have,
	// even though the messages themselves go back to the broker.
	events := h.awaitEvents(1)
	require.Equal(t, wire.StatusFailed, events[0].Status)
	require.Equal(t, string(wire.CodeInternal), events[0].ErrorCode)
}

func TestProduceFailureDoesNotStopThePartition(t *testing.T) {
	h := newHarness(t, nil)
	h.prod.err = errors.New("broker unavailable")

	accountID := uuid.NewV7()
	var acked acks
	job := broker.Job{
		Topic:  "fx.orders",
		Msgs:   []broker.Message{orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 10)},
		Commit: acked.fn,
	}
	require.NoError(t, h.engine.Handle(context.Background(), job))

	require.Eventually(t, func() bool { return len(h.applier.snapshot()) == 1 },
		time.Second, 5*time.Millisecond,
		"the apply happens regardless of whether the status message made it")
	require.Eventually(t, func() bool { return acked.got() == 1 },
		time.Second, 5*time.Millisecond,
		"the row in Postgres is the durable record, so a lost status is not a reason to redo the work")
}

func TestQuoteFromABrokenClockIsDiscarded(t *testing.T) {
	h := newHarness(t, func(e *Engine) { e.CmdMaxSkew = 5 * time.Second })
	now := time.Now().UTC()

	raw, err := json.Marshal(map[string]any{
		"timestamp": now.Add(time.Hour).UnixNano(),
		"quotes":    []map[string]any{{"symbol": "GBPUSD", "bid": "1.26", "ask": "1.2601"}},
	})
	require.NoError(t, err)
	b, err := wire.ParseQuoteBatch(raw)
	require.NoError(t, err)

	applied, discarded := h.quotes.Apply(b, 5*time.Second, now)
	require.Zero(t, applied, "a producer with a broken clock must not be able to pin a price that never expires")
	require.Equal(t, 1, discarded)
}

func TestQuoteWorkerIgnoresANewerStampOlderBatch(t *testing.T) {
	cache := quote.NewCache()
	now := time.Now().UTC()
	seedQuote(t, cache, "EURUSD", "1.10000", "1.10010", now)

	// A batch stamped in the past must not replace a newer price: two quote
	// publishers can interleave, and last-to-arrive is not last-to-happen.
	raw, err := json.Marshal(map[string]any{
		"timestamp": now.Add(-time.Minute).UnixNano(),
		"quotes":    []map[string]any{{"symbol": "EURUSD", "bid": "1.00000", "ask": "1.00010"}},
	})
	require.NoError(t, err)
	b, err := wire.ParseQuoteBatch(raw)
	require.NoError(t, err)
	applied, discarded := cache.Apply(b, 5*time.Second, now)
	require.Zero(t, applied)
	require.Equal(t, 1, discarded)

	q, ok := cache.Get("EURUSD")
	require.True(t, ok)
	require.Equal(t, "1.10010", q.Ask.StringFixed(5))
}

// Helpers -----------------------------------------------------------------

// seedQuote puts a price into the cache through the same decode path the quote
// consumer uses, so an entry carries the batch's timestamp. A Quote built by hand
// has no stamp, and every command would then read as QUOTE_STALE.
func seedQuote(t *testing.T, c *quote.Cache, symbol, bid, ask string, stamp time.Time) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"timestamp": stamp.UnixNano(),
		"quotes":    []map[string]any{{"symbol": symbol, "bid": bid, "ask": ask}},
	})
	require.NoError(t, err)
	b, err := wire.ParseQuoteBatch(raw)
	require.NoError(t, err)
	applied, _ := c.Apply(b, 5*time.Second, time.Now().UTC())
	require.Equal(t, 1, applied, "the seed price must actually land in the cache")
}

func manyOrders(accountID uuid.UUID, n int) []broker.Message {
	out := make([]broker.Message, 0, n)
	for i := 0; i < n; i++ {
		out = append(out, orderMsg(accountID, uuid.NewV7(), "EURUSD", "BUY", 1))
	}
	return out
}

func reStamp(t *testing.T, raw []byte, ts int64) []byte {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	m["timestamp"] = ts
	out, err := json.Marshal(m)
	require.NoError(t, err)
	return out
}

func withCommand(t *testing.T, raw []byte, ct wire.CommandType) []byte {
	t.Helper()
	var m map[string]any
	require.NoError(t, json.Unmarshal(raw, &m))
	m["command_type"] = string(ct)
	out, err := json.Marshal(m)
	require.NoError(t, err)
	return out
}

func itoa(v int64) string {
	out, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(out)
}
