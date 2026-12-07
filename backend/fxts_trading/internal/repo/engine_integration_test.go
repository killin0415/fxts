package repo

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/shopspring/decimal"

	"github.com/stretchr/testify/require"

	"fxts_trading/internal/exec"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// These wire the real engine to a real PostgreSQL: validation, batching, the
// transaction, the drain, the status events and the acknowledgment, in that
// order. The unit tests in internal/exec pin the engine's shape against a fake
// applier; these pin what happens when the applier is a database that can refuse,
// conflict and commit.
//
//	INTEGRATION=1 go test ./internal/repo/ -race

// recorder stands in for the broker. Only the events and the acknowledgments
// matter here: the work itself is asserted against PostgreSQL.
type recorder struct {
	mu     sync.Mutex
	events []wire.Event
	acked  int
}

func (r *recorder) Produce(_ context.Context, msgs []broker.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range msgs {
		var ev wire.Event
		if err := json.Unmarshal(m.Value, &ev); err != nil {
			return err
		}
		r.events = append(r.events, ev)
	}
	return nil
}

func (r *recorder) Close() error { return nil }

func (r *recorder) all() []wire.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]wire.Event(nil), r.events...)
}

// await waits for n events and returns them in publish order, which is the order
// a consumer of fx.trades sees.
func (r *recorder) await(t *testing.T, n int) []wire.Event {
	t.Helper()
	require.Eventually(t, func() bool { return len(r.all()) >= n },
		10*time.Second, 5*time.Millisecond, "expected %d events, saw %v", n, describe(r.all()))
	events := r.all()
	require.Len(t, events, n)
	return events
}

// job returns a Job whose Commit counts acknowledgments, so a test can assert the
// offset moved without racing on a plain counter: Commit runs on the engine's
// goroutine.
func (r *recorder) job(msgs []broker.Message) broker.Job {
	return broker.Job{Topic: "fx.orders", Msgs: msgs, Commit: func() error {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.acked++
		return nil
	}}
}

func (r *recorder) commits() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.acked
}

// awaitTotal waits for n events across a set of workers, then returns all of them,
// grouped per worker in publish order.
func awaitTotal(t *testing.T, recs []*recorder, n int) []wire.Event {
	t.Helper()
	require.Eventually(t, func() bool {
		total := 0
		for _, r := range recs {
			total += len(r.all())
		}
		return total >= n
	}, 15*time.Second, 5*time.Millisecond, "expected %d events across %d workers", n, len(recs))

	out := []wire.Event{}
	for _, r := range recs {
		out = append(out, r.all()...)
	}
	return out
}

func describe(events []wire.Event) []string {
	out := make([]string, 0, len(events))
	for _, e := range events {
		out = append(out, string(e.Status)+" "+e.ErrorCode+" "+e.Error)
	}
	return out
}

// eventData decodes an event's data block the way a consumer of fx.trades does. The
// wire carries it as bytes, so asserting on a value here goes through the same JSON
// a reader would (docs/adr/fxts_common/0004): an event whose data block cannot be
// decoded is a bug this test should surface rather than a nil map.
func eventData(t *testing.T, ev wire.Event) map[string]any {
	t.Helper()
	require.NotEmpty(t, ev.Data, "an OK event carries the data block a reader applies")
	var m map[string]any
	require.NoError(t, json.Unmarshal(ev.Data, &m))
	return m
}

type engineHarness struct {
	engine  *exec.Engine
	prod    *recorder
	quotes  *quote.Cache
	stopped chan struct{}
	cancel  context.CancelFunc
}

// startEngine runs one partition worker against the real database with the
// freshness and retry settings the deployed service uses. Passing an existing
// quote cache is how a test gives several workers the same price snapshot, as one
// quote consumer does in the deployed process.
func startEngine(t *testing.T, db *DB, maxMsgs int, quotes *quote.Cache) *engineHarness {
	t.Helper()
	if quotes == nil {
		quotes = quote.NewCache()
	}
	prod := &recorder{}

	engine := exec.NewEngine(exec.Engine{
		Applier:        db,
		Producer:       prod,
		Quotes:         quotes,
		Topic:          "fx.orders",
		Trades:         "fx.trades",
		MaxMsgs:        maxMsgs,
		MaxAge:         20 * time.Millisecond,
		Retries:        3,
		TxTimeout:      2 * time.Second,
		QuoteMaxAge:    time.Second,
		CmdMaxAge:      30 * time.Second,
		CmdMaxSkew:     5 * time.Second,
		ShutdownBudget: 2 * time.Second,
	})

	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		_ = engine.Run(ctx)
		close(stopped)
	}()
	t.Cleanup(func() {
		cancel()
		<-stopped
	})
	return &engineHarness{engine: engine, prod: prod, quotes: quotes, stopped: stopped, cancel: cancel}
}

// send delivers one job, as a broker's Handler would, and fails the test if the
// engine refused to take it.
func (h *engineHarness) send(t *testing.T, msgs ...broker.Message) {
	t.Helper()
	job := h.prod.job(msgs)
	require.NoError(t, h.engine.Handle(context.Background(), job))
}

// seedPrices puts a price in the cache through the decode path the quote consumer
// uses, so the entry carries a timestamp the freshness check can read. The cache
// keeps the newer stamp, so calling this again is how a test keeps a long run
// inside QuoteMaxAge.
func seedPrices(t *testing.T, c *quote.Cache, symbol, bid, ask string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"timestamp": time.Now().UnixNano(),
		"quotes":    []map[string]any{{"symbol": symbol, "bid": bid, "ask": ask}},
	})
	require.NoError(t, err)
	batch, err := wire.ParseQuoteBatch(raw)
	require.NoError(t, err)
	applied, _ := c.Apply(batch, 5*time.Second, time.Now())
	require.Equal(t, 1, applied, "the seed price must land in the cache")
}

// envelope builds a command message the way a sender would, so every test here
// goes through the real parser rather than pasting a decoded Item together.
func envelope(t *testing.T, ct wire.CommandType, source string, payload any, account uuid.UUID) broker.Message {
	t.Helper()
	body, err := json.Marshal(payload)
	require.NoError(t, err)
	raw, err := json.Marshal(map[string]any{
		"command_id":   uuid.NewV7().String(),
		"command_type": string(ct),
		"source":       source,
		"timestamp":    time.Now().Add(-time.Millisecond).UnixNano(), // producer clock precedes hand-off
		"payload":      json.RawMessage(body),
	})
	require.NoError(t, err)
	return broker.Message{
		Topic:       "fx.orders",
		Key:         account.String(),
		Value:       raw,
		PublishTime: time.Now(),
	}
}

func msgCreate(t *testing.T, account, user uuid.UUID, balance string) broker.Message {
	return envelope(t, wire.CreateAccount, wire.SourceUser, map[string]any{
		"user_id": user.String(), "account_id": account.String(), "balance": balance,
	}, account)
}

func msgPlace(t *testing.T, account, order uuid.UUID, symbol, side string, amount int64) broker.Message {
	return envelope(t, wire.PlaceOrder, wire.SourceUser, map[string]any{
		"user_id": uuid.NewV7().String(), "account_id": account.String(),
		"order_id": order.String(), "symbol": symbol, "side": side, "amount": amount,
	}, account)
}

func msgClose(t *testing.T, account, order, closeID uuid.UUID, source string) broker.Message {
	return envelope(t, wire.CloseOrder, source, map[string]any{
		"user_id": uuid.NewV7().String(), "account_id": account.String(),
		"close_id": closeID.String(), "order_id": order.String(),
	}, account)
}

// The full path: a command that reaches Postgres is answered on fx.trades and
// acknowledged only afterwards.
func TestEngineAnswersFromTheDatabase(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()

	h.send(t, msgCreate(t, account, user, "1000"))
	events := h.prod.await(t, 1)
	require.Equal(t, wire.StatusOK, events[0].Status)
	require.Equal(t, account, *events[0].AccountID)

	h.send(t, msgPlace(t, account, order, "EURUSD", "BUY", 100))
	events = h.prod.await(t, 2)
	require.Equal(t, wire.StatusOK, events[1].Status)
	require.Equal(t, "10.8512000000", eventData(t, events[1])["margin"],
		"priced against the cached ask, at the leverage the wire specifies")

	// The price has moved since the open, which is the only reason the balance
	// changes at all: a close at the open price would realize nothing.
	seedPrices(t, h.quotes, "EURUSD", "1.09990", "1.10000")
	h.send(t, msgClose(t, account, order, uuid.NewV7(), wire.SourceUser))
	events = h.prod.await(t, 3)
	require.Equal(t, wire.StatusOK, events[2].Status)
	closed := eventData(t, events[2])
	require.Equal(t, "1.4880000000", closed["balance_change"], "the PnL, and nothing else")
	require.Equal(t, "1001.4880000000", closed["balance_after"])
	require.Equal(t, "1001.4880000000", closed["quota_after"],
		"the close releases the margin, so nothing is locked any more")

	require.Equal(t, 3, h.prod.commits(), "one acknowledgment per job, after the events")
	assertQuotaInvariant(t, db, account)
}

// A close whose order was created in the same batch must be able to see it, which
// is why a flush runs places before closes.
func TestEnginePlacesBeforeItCloses(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	h.send(t, msgCreate(t, account, user, "1000"))
	h.prod.await(t, 1)

	// One batch, opened and closed inside it: the place and the close land in the
	// same flush, so the close must find the order the same flush just wrote.
	h.send(t,
		msgPlace(t, account, order, "EURUSD", "BUY", 100),
		msgClose(t, account, order, uuid.NewV7(), wire.SourceUser),
	)
	events := h.prod.await(t, 3)

	require.Equal(t, wire.StatusOK, events[1].Status)
	require.Equal(t, wire.StatusOK, events[2].Status,
		"a close in the same batch as its open is not a missing order")

	s := db.snapshot(t, account)
	require.Equal(t, 0, s.Open)
	require.Equal(t, 1, s.Closes)
	assertQuotaInvariant(t, db, account)
}

// Redelivery is routine: an offset commit that never reached the broker means the
// same command arrives again. The second application must give the same answer and
// move the money once.
func TestEngineAbsorbsARedeliveredJob(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	h.send(t, msgCreate(t, account, user, "1000"))
	h.prod.await(t, 1)

	// The same messages twice, exactly as a broker that lost the commit delivers
	// them: the same command_ids and the same payload.
	msgs := []broker.Message{msgPlace(t, account, order, "EURUSD", "BUY", 100)}
	h.send(t, msgs...)
	events := h.prod.await(t, 2)
	require.Equal(t, wire.StatusOK, events[1].Status)

	// The price moves between the two deliveries: a recomputation would answer a
	// different number than the one the database actually used.
	seedPrices(t, h.quotes, "EURUSD", "1.10000", "1.10010")
	h.send(t, msgs...)
	events = h.prod.await(t, 3)

	require.Equal(t, wire.StatusOK, events[2].Status,
		"a replay of a command that succeeded is a success, not a conflict")
	require.Equal(t, events[1].Data, events[2].Data,
		"the answer is the stored row, not a recomputation at the new price")

	require.Equal(t, 3, h.prod.commits(),
		"both deliveries are acknowledged, along with the create that preceded them")
	s := db.snapshot(t, account)
	require.Equal(t, 1, s.Open, "the order row exists once")
	require.True(t, s.Quota.Equal(decimal.RequireFromString("989.1488")), "the margin was taken once")
	assertQuotaInvariant(t, db, account)
}

// A batch a guard rolls back is drained item by item, and the drain has to name
// each item's own reason — from the real database, not from a fake.
func TestEngineAnswersAMixedBatchWithRealDiagnosis(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	funded, poor, ghost, user := uuid.NewV7(), uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	h.send(t, msgCreate(t, funded, user, "1000"), msgCreate(t, poor, user, "1"))
	events := h.prod.await(t, 2)
	require.Equal(t, wire.StatusOK, events[0].Status)
	require.Equal(t, wire.StatusOK, events[1].Status)

	// One order the account can fund, one it cannot, and one whose account does not
	// exist, delivered together in one batch. The batch reads all three accounts,
	// writes the one order and answers the other two itself — no rollback, and the
	// answers are the ones the one-at-a-time path would have given.
	h.send(t,
		msgPlace(t, funded, uuid.NewV7(), "EURUSD", "BUY", 100),
		msgPlace(t, poor, uuid.NewV7(), "EURUSD", "BUY", 100),
		msgPlace(t, ghost, uuid.NewV7(), "EURUSD", "BUY", 1),
	)
	events = h.prod.await(t, 5)

	require.Equal(t, wire.StatusOK, events[2].Status, "the funded order went through")
	require.Equal(t, wire.StatusRejected, events[3].Status)
	require.Equal(t, string(wire.CodeInsufficientQuota), events[3].ErrorCode)
	require.Equal(t, string(wire.CodeAccountNotFound), events[4].ErrorCode)
	require.Equal(t, 2, h.prod.commits(), "a batch that answered per item is still acknowledged once")

	require.Equal(t, 1, db.snapshot(t, funded).Open)
	require.Equal(t, 0, db.snapshot(t, poor).Open, "the refused order left no row")
	assertQuotaInvariant(t, db, funded)
	assertQuotaInvariant(t, db, poor)
}

// Several workers on one account is what the ADRs hand to PostgreSQL. No fake can
// tell us whether the guards hold under real row locks, whether a loser sees the
// winner's commit, or whether the money stays consistent afterwards.
func TestSeveralEnginesOnOneAccount(t *testing.T) {
	db := testDB(t)

	const engines = 4
	const perEngine = 16
	const chunk = 4

	quotes := quote.NewCache()
	seedPrices(t, quotes, "EURUSD", "1.08500", "1.08512")

	account, user := uuid.NewV7(), uuid.NewV7()
	first := startEngine(t, db, 1, quotes)
	first.send(t, msgCreate(t, account, user, "100000"))
	require.Equal(t, wire.StatusOK, first.prod.await(t, 1)[0].Status)

	// Each worker has its own queue, its own transactions and its own record of
	// what it answered — as it does in the deployed service, where one account's
	// commands can be served by several partition workers at once.
	var (
		wg      sync.WaitGroup
		recs    []*recorder
		harness []*engineHarness
		orders  [][]uuid.UUID
	)
	for e := 0; e < engines; e++ {
		h := startEngine(t, db, 8, quotes)
		recs = append(recs, h.prod)
		harness = append(harness, h)

		ids := make([]uuid.UUID, perEngine)
		msgs := make([]broker.Message, perEngine)
		for i := range ids {
			ids[i] = uuid.NewV7()
			msgs[i] = msgPlace(t, account, ids[i], "EURUSD", "BUY", 10)
		}
		orders = append(orders, ids)

		worker := h // the harness slice keeps growing, so the goroutine holds this one
		wg.Add(1)
		go func(e int) {
			defer wg.Done()
			for start := 0; start < len(msgs); start += chunk {
				end := min(start+chunk, len(msgs))
				job := worker.prod.job(msgs[start:end])
				if err := worker.engine.Handle(context.Background(), job); err != nil {
					t.Errorf("engine %d: %v", e, err)
					return
				}
			}
		}(e)
	}
	wg.Wait()

	events := awaitTotal(t, recs, engines*perEngine)
	for _, ev := range events {
		require.Equal(t, wire.StatusOK, ev.Status,
			"every order here is well inside the quota, so anything else is a bug: %s %s",
			ev.ErrorCode, ev.Error)
	}

	s := db.snapshot(t, account)
	require.Equal(t, engines*perEngine, s.Open, "every order exists, exactly once")
	assertQuotaInvariant(t, db, account)

	// Now close half of them, from whichever worker happens to be holding the
	// account: the credit path races the debit path on the same row.
	seedPrices(t, quotes, "EURUSD", "1.08500", "1.08512")
	for e := 0; e < engines; e++ {
		msgs := make([]broker.Message, 0, perEngine/2)
		for i := 0; i < perEngine/2; i++ {
			msgs = append(msgs, msgClose(t, account, orders[e][i], uuid.NewV7(), wire.SourceUser))
		}
		worker := harness[e]
		wg.Add(1)
		go func(e int) {
			defer wg.Done()
			for start := 0; start < len(msgs); start += chunk {
				end := min(start+chunk, len(msgs))
				job := worker.prod.job(msgs[start:end])
				if err := worker.engine.Handle(context.Background(), job); err != nil {
					t.Errorf("engine %d close: %v", e, err)
					return
				}
			}
		}(e)
	}
	wg.Wait()

	closedCount := engines * perEngine / 2
	events = awaitTotal(t, recs, engines*perEngine+closedCount)
	for _, ev := range events {
		require.NotEqual(t, wire.StatusFailed, ev.Status,
			"a conflict is retried, not reported: %s", ev.Error)
		if ev.CommandType == string(wire.CloseOrder) {
			require.Equal(t, wire.StatusOK, ev.Status,
				"these closes name orders that exist: %s %s", ev.ErrorCode, ev.Error)
		}
	}

	s = db.snapshot(t, account)
	require.Equal(t, closedCount, s.Closes, "one close row per closed order")
	require.Equal(t, engines*perEngine-closedCount, s.Open)
	assertQuotaInvariant(t, db, account)
}

// Quote freshness is enforced where the command is priced, so a feed that stops
// answers QUOTE_STALE rather than trading on a stale price — and the offset is
// still committed, because a refused command is an answer.
func TestEngineRefusesAStaleFeed(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	account, user := uuid.NewV7(), uuid.NewV7()
	h.send(t, msgCreate(t, account, user, "1000"))
	h.prod.await(t, 1)

	time.Sleep(1100 * time.Millisecond) // past QuoteMaxAge
	h.send(t, msgPlace(t, account, uuid.NewV7(), "EURUSD", "BUY", 100))

	events := h.prod.await(t, 2)
	require.Equal(t, wire.StatusRejected, events[1].Status)
	require.Equal(t, string(wire.CodeQuoteStale), events[1].ErrorCode)
	require.Zero(t, db.snapshot(t, account).Open, "a stale price opens nothing")
	require.Equal(t, 2, h.prod.commits(), "a refusal is an answer, so the partition moves on")
}

// The timing pair end to end: through the engine, recv_at is the instant Handle read
// the message off the broker — later than the message's publish time, which is the
// queue time the SLO is written against — and commit_at is the instant the batch
// transaction committed. The envelope's timestamp stays on created_at, so all three
// survive as separate readings of the same command.
func TestEngineStampsWhenItReadTheCommandAndWhenItCommitted(t *testing.T) {
	db := testDB(t)
	h := startEngine(t, db, 4, nil)
	seedPrices(t, h.quotes, "EURUSD", "1.08500", "1.08512")

	account, user, order := uuid.NewV7(), uuid.NewV7(), uuid.NewV7()
	h.send(t, msgCreate(t, account, user, "1000"))
	h.prod.await(t, 1)

	msg := msgPlace(t, account, order, "EURUSD", "BUY", 100)
	h.send(t, msg)
	events := h.prod.await(t, 2)
	require.Equal(t, wire.StatusOK, events[1].Status)

	recv, commit := orderTimes(t, db, order)
	require.NotNil(t, recv, "a command the engine read carries the instant it was read")
	require.NotNil(t, commit, "a command the engine committed carries the instant it became durable")

	require.GreaterOrEqual(t, *recv, msg.PublishTime.UnixNano(),
		"recv_at is the hand-off, so it cannot precede the message being produced")

	var created int64
	require.NoError(t, db.pool.QueryRow(context.Background(),
		`SELECT created_at FROM orders WHERE order_id = $1`, pguuid.To(order)).Scan(&created))
	require.NotEqual(t, created, *recv,
		"the envelope's timestamp and the receive instant are different readings, so one row keeps both")
	require.GreaterOrEqual(t, *commit, *recv)
}
