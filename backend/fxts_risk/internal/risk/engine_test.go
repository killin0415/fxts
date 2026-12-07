package risk

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/repo"
	"fxts_risk/internal/state"

	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/require"
)

// The fakes stand in for the two things a pass touches: the broker it publishes to
// and the database it reconciles against. Everything else is the real engine,
// including the clock — which is a field so a test can decide what "stale" and
// "expired" mean instead of sleeping.
type fakeProducer struct {
	batches [][]broker.Message
	err     error
}

func (f *fakeProducer) Produce(_ context.Context, msgs []broker.Message) error {
	if f.err != nil {
		return f.err
	}
	f.batches = append(f.batches, msgs)
	return nil
}

func (f *fakeProducer) Close() error { return nil }

// sentMessages flattens every message the engine has published.
func (f *fakeProducer) sent() []broker.Message {
	var out []broker.Message
	for _, b := range f.batches {
		out = append(out, b...)
	}
	return out
}

type fakeDB struct {
	snap  repo.Snapshot
	err   error
	calls int
}

func (f *fakeDB) Snapshot(_ context.Context) (repo.Snapshot, error) {
	f.calls++
	if f.err != nil {
		return repo.Snapshot{}, f.err
	}
	return f.snap, nil
}

func (f *fakeDB) SnapshotAccounts(_ context.Context, ids []uuid.UUID) (repo.Snapshot, error) {
	if f.err != nil {
		return repo.Snapshot{}, f.err
	}
	want := make(map[uuid.UUID]bool)
	for _, id := range ids {
		want[id] = true
	}
	var snap repo.Snapshot
	for _, row := range f.snap.Accounts {
		if want[row.AccountID] {
			snap.Accounts = append(snap.Accounts, row)
		}
	}
	for _, row := range f.snap.Orders {
		if want[row.AccountID] {
			snap.Orders = append(snap.Orders, row)
		}
	}
	return snap, nil
}

// clock is a controllable now. One clock serves the engine, the quote cache and the
// pending TTL, so advancing it moves all three together the way real time does.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func (c *clock) advance(d time.Duration) { c.t = c.t.Add(d) }

type harness struct {
	t       *testing.T
	engine  *Engine
	view    *state.View
	cache   *quote.Cache
	prod    *fakeProducer
	db      *fakeDB
	clock   *clock
	commits int
}

func newHarness(t *testing.T, snap repo.Snapshot) *harness {
	t.Helper()
	h := &harness{
		t:     t,
		prod:  &fakeProducer{},
		db:    &fakeDB{snap: snap},
		clock: &clock{t: time.Unix(1_700_000_000, 0)},
	}
	h.view = state.New()
	h.cache = quote.NewCache()
	h.engine = New(Config{
		StopoutLevel:     decimal.RequireFromString("0.5"),
		QuoteMaxAge:      time.Second,
		SyncInterval:     60 * time.Second,
		CloseMaxAttempts: 3,
		ClosePendingTTL:  30 * time.Second,
		QuoteQueueMax:    8,
		TradeQueueMax:    8,
		TopicOrders:      "fx.orders",
	}, h.view, h.cache, h.prod, h.db)
	h.engine.SetClock(h.clock.now)
	return h
}

// quotePass runs one pass over quote messages and reports whether its offsets were
// committed and what the handler was told.
func (h *harness) quotePass(msgs ...broker.Message) (committed bool, handlerErr error) {
	h.t.Helper()
	job := broker.Job{
		Topic:     "fx.quotes",
		Partition: 0,
		Msgs:      msgs,
		Commit:    func() error { h.commits++; return nil },
	}
	req := &request{job: job, done: make(chan error, 1)}
	h.engine.quotePass(context.Background(), []*request{req})
	return h.commits > 0, <-req.done
}

// tradePass runs one pass over fx.trades messages.
func (h *harness) tradePass(msgs ...broker.Message) (committed bool, handlerErr error) {
	h.t.Helper()
	before := h.commits
	job := broker.Job{
		Topic:     "fx.trades",
		Partition: 1,
		Msgs:      msgs,
		Commit:    func() error { h.commits++; return nil },
	}
	req := &request{job: job, done: make(chan error, 1)}
	h.engine.startTrades(h.t.Context(), []*request{req})
	if h.engine.readingTrades {
		h.engine.finishTrades(h.t.Context(), <-h.engine.tradeReads)
	}
	return h.commits > before, <-req.done
}

func (h *harness) quote(symbol, ask, bid string) broker.Message {
	h.t.Helper()
	return h.quoteAt(symbol, ask, bid, h.clock.now())
}

// quoteAt stamps a quote deliberately, so a test can say "this price arrived late"
// rather than only "this price arrived".
func (h *harness) quoteAt(symbol, ask, bid string, at time.Time) broker.Message {
	h.t.Helper()
	return broker.Message{
		Topic: "fx.quotes",
		Key:   symbol,
		Value: []byte(fmt.Sprintf(
			`{"timestamp":%d,"quotes":[{"symbol":%q,"ask":%q,"bid":%q}]}`,
			at.UnixNano(), symbol, ask, bid,
		)),
	}
}

// sent is one FORCE_CLOSE as it appears on fx.orders.
type sent struct {
	SchemaVersion int    `json:"schema_version"`
	CommandID     string `json:"command_id"`
	CommandType   string `json:"command_type"`
	Source        string `json:"source"`
	Timestamp     int64  `json:"timestamp"`
	Payload       struct {
		UserID    string `json:"user_id"`
		AccountID string `json:"account_id"`
		CloseID   string `json:"close_id"`
		OrderID   string `json:"order_id"`
	} `json:"payload"`
}

func (h *harness) decode(m broker.Message) sent {
	h.t.Helper()
	var s sent
	require.NoError(h.t, json.Unmarshal(m.Value, &s))
	return s
}

func (h *harness) closes() []sent {
	h.t.Helper()
	var out []sent
	for _, m := range h.prod.sent() {
		out = append(out, h.decode(m))
	}
	return out
}

// refusal builds a REJECTED event for a close the engine published.
func (h *harness) refusal(commandID, accountID, orderID string, code wire.Code) broker.Message {
	return broker.Message{
		Topic: "fx.trades",
		Key:   accountID,
		Value: []byte(fmt.Sprintf(
			`{"schema_version":1,"command_id":%q,"command_type":"FORCE_CLOSE",`+
				`"source":"RISK_ENGINE","account_id":%q,"timestamp":%d,`+
				`"status":"REJECTED","error_code":%q,"error":"refused for the test"}`,
			commandID, accountID, h.clock.now().UnixNano(), string(code),
		)),
	}
}

// okClose builds the OK event trading publishes after it has executed a close.
func (h *harness) okClose(commandID, accountID, orderID, symbol, balanceChange string) broker.Message {
	return broker.Message{
		Topic: "fx.trades",
		Key:   accountID,
		Value: []byte(fmt.Sprintf(
			`{"schema_version":1,"command_id":%q,"command_type":"FORCE_CLOSE",`+
				`"source":"RISK_ENGINE","account_id":%q,"timestamp":%d,"status":"OK",`+
				`"data":{"close_id":"019e0000-0000-7000-8000-000000000099",`+
				`"order_id":%q,"symbol":%q,"close_quote":"1.0500000000",`+
				`"balance_change":%q,"margin_returned":"1100.0000000000"}}`,
			commandID, accountID, h.clock.now().UnixNano(), orderID, symbol, balanceChange,
		)),
	}
}

var (
	acctA  = uuid.MustParse("019e0000-0000-7000-8000-00000000000a")
	acctB  = uuid.MustParse("019e0000-0000-7000-8000-00000000000b")
	order1 = uuid.MustParse("019e0000-0000-7000-8000-000000000001")
	order2 = uuid.MustParse("019e0000-0000-7000-8000-000000000002")
)

// breachedSnapshot is the book one test case at a time: balance 1000, a BUY of
// 10000 at 1.1 with margin 1100. An ask of 1.055 puts Equity at 550 over Used
// Margin of 1100, which is a Margin Level of exactly 0.5 — the level at which the
// engine acts.
func breachedSnapshot(accountID uuid.UUID, orders ...uuid.UUID) repo.Snapshot {
	margin := decimal.RequireFromString("1100.0000000000")
	total := margin.Mul(decimal.NewFromInt(int64(len(orders))))
	snap := repo.Snapshot{
		Accounts: []repo.AccountRow{{
			AccountID: accountID,
			Balance:   decimal.RequireFromString("1000"),
			Quota:     decimal.RequireFromString("1000").Sub(total),
			Status:    "ACTIVE",
		}},
	}
	for _, id := range orders {
		snap.Orders = append(snap.Orders, repo.OrderRow{
			OrderID: id, AccountID: accountID,
			Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
			Quote:  decimal.RequireFromString("1.1000000000"),
			Margin: margin,
		})
	}
	return snap
}

// A breach closes every open position of the account in one burst, keyed by the
// account_id, and only then commits: a decision Kafka believes was acted on but
// that was never sent is a position nobody is watching.
func TestBreachPublishesOneBurstThenCommits(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1, order2))
	require.Len(t, h.view.Replace(h.db.snap), 0, "the snapshot must satisfy quota = balance − Σ margin")

	committed, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
	require.NoError(t, err)
	require.True(t, committed, "a decided pass must commit its offsets")

	require.Len(t, h.prod.batches, 1, "one pass produces one Produce, not one per close")
	closes := h.closes()
	require.Len(t, closes, 2)

	ids := make([]string, 0, 2)
	for _, c := range closes {
		require.Equal(t, 1, c.SchemaVersion)
		require.Equal(t, "FORCE_CLOSE", c.CommandType)
		require.Equal(t, wire.SourceRiskEngine, c.Source, "trading honors a force close only from this source")
		require.Equal(t, wire.UserUnknown.String(), c.Payload.UserID,
			"this service has no idea who owns an account, and trading records nothing from this field")
		require.Equal(t, acctA.String(), c.Payload.AccountID)
		require.NotEqual(t, uuid.Nil().String(), c.Payload.CloseID)
		require.NotEqual(t, uuid.Nil().String(), c.Payload.OrderID)
		require.NotEmpty(t, c.CommandID, "every attempt carries a fresh command_id")
		ids = append(ids, c.Payload.OrderID)
	}
	require.ElementsMatch(t, []string{order1.String(), order2.String()}, ids)

	for _, m := range h.prod.batches[0] {
		require.Equal(t, "fx.orders", m.Topic)
		require.Equal(t, acctA.String(), m.Key, "the key is the account_id, which keeps one account ordered")
		require.Equal(t, wire.SourceRiskEngine, m.Headers["source"])
	}

	require.Equal(t, 2, h.view.PendingCount())
	require.Equal(t, 2, h.engine.Stats().ClosesPublished)
}

// A publish failure leaves the offsets where they were. That is the whole retry
// mechanism: the same records come back, the same state gives the same decision,
// and the same close_id makes the resend a replay rather than a second close.
func TestPublishFailureLeavesOffsetsUncommitted(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)
	h.prod.err = errors.New("broker said no")

	committed, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.Error(t, err)
	require.False(t, committed, "a close that was not sent must not be acknowledged")
	require.Empty(t, h.prod.batches)

	p, ok := h.view.PendingFor(order1)
	require.True(t, ok, "the position stays claimed")
	require.Equal(t, 0, p.Attempts, "nothing was sent, so nothing was tried")
}

// An unanswered close is not re-sent every pass: the TTL is trading's answer
// arriving, and a repeat inside it would be noise that trading answers as a replay.
func TestUnansweredCloseWaitsForThePendingTTL(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	first := h.closes()[0]

	for i := 0; i < 3; i++ {
		h.clock.advance(200 * time.Millisecond)
		_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
		require.NoError(t, err)
	}
	require.Len(t, h.closes(), 1, "one close_id, one publish, until the TTL passes")

	h.clock.advance(31 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)

	again := h.closes()
	require.Len(t, again, 2)
	require.Equal(t, first.Payload.CloseID, again[1].Payload.CloseID,
		"a retry reuses the close_id, because trading deduplicates on it")
	require.NotEqual(t, first.CommandID, again[1].CommandID,
		"the command_id is fresh, so trading's CMD_MAX_AGE does not age the retry out")

	p, ok := h.view.PendingFor(order1)
	require.True(t, ok)
	require.Equal(t, 2, p.Attempts)
}

// A retriable refusal means the market or a clock was wrong, not the order. The
// claim survives and the next pass retries promptly rather than waiting out the TTL.
func TestRetriableRefusalRetriesTheSameCloseID(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	first := h.closes()[0]

	for _, code := range []wire.Code{wire.CodeQuoteStale, wire.CodeNoQuote, wire.CodeInternal} {
		published := h.closes()
		last := published[len(published)-1]
		committed, err := h.tradePass(h.refusal(last.CommandID, acctA.String(), order1.String(), code))
		require.NoError(t, err)
		require.True(t, committed, "a refusal is information the pass acted on, so its offsets move")

		h.clock.advance(300 * time.Millisecond)
		_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
		require.NoError(t, err)
	}

	closes := h.closes()
	require.Len(t, closes, 3, "the third refusal exhausts CLOSE_MAX_ATTEMPTS, so it is not retried again")
	for _, c := range closes {
		require.Equal(t, first.Payload.CloseID, c.Payload.CloseID)
	}
	require.Len(t, uniqueCommandIDs(closes), 3, "every attempt is a fresh command")

	p, ok := h.view.PendingFor(order1)
	require.True(t, ok)
	require.Equal(t, 3, p.Attempts, "a retriable refusal consumes an attempt")
	require.Equal(t, wire.CodeInternal, p.Refused)
}

// Trading answering a code that cannot answer a force close means the two services
// disagree about something structural. Neither retrying forever nor dropping the
// position is honest, so the claim is held for one window and the reconcile decides.
func TestPermanentRefusalDropsThePosition(t *testing.T) {
	for _, code := range []wire.Code{
		wire.CodeOrderNotOpen, wire.CodeOrderConflict,
		wire.CodeAccountNotFound, wire.CodeAccountDeleted,
	} {
		t.Run(string(code), func(t *testing.T) {
			h := newHarness(t, breachedSnapshot(acctA, order1))
			h.view.Replace(h.db.snap)

			_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
			require.NoError(t, err)
			first := h.closes()[0]

			_, err = h.tradePass(h.refusal(first.CommandID, acctA.String(), order1.String(), code))
			require.NoError(t, err)

			require.Zero(t, h.view.PendingCount(), "the claim is released with the position")
			a, ok := h.view.Account(acctA)
			require.True(t, ok)
			require.Empty(t, a.Positions, "trading is right about this order and we are not")

			for i := 0; i < 3; i++ {
				h.clock.advance(10 * time.Second)
				_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
				require.NoError(t, err)
			}
			require.Len(t, h.closes(), 1, "a position trading says is gone is not asked for again")
		})
	}
}

// A code that should never answer our close is reported loudly and left alone: it
// means our envelope or our vocabulary is wrong, which a retry cannot fix.
func TestUnexpectedRefusalHoldsTheClaimRatherThanRetrying(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	first := h.closes()[0]

	_, err = h.tradePass(h.refusal(first.CommandID, acctA.String(), order1.String(), wire.CodeValidation))
	require.NoError(t, err)

	h.clock.advance(1 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1, "a permanent code is not retried inside its window")

	a, ok := h.view.Account(acctA)
	require.True(t, ok)
	require.Len(t, a.Positions, 1, "the position stays watched, because VALIDATION says nothing about it")

	h.clock.advance(31 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 2, "after the window it is asked for again, with a fresh close_id")
	require.NotEqual(t, first.Payload.CloseID, h.closes()[1].Payload.CloseID)
}

// Exhausting CLOSE_MAX_ATTEMPTS releases the position to be decided again rather
// than replaying a close_id trading has already refused.
func TestAttemptsExhaustedThenAFreshCloseID(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	first := h.closes()[0]

	for attempt := 1; attempt < 3; attempt++ {
		// Each refusal names the command_id of the attempt it answers, the way
		// trading's event does: a refusal for an older attempt is an event this
		// process has already applied, and deduplicating it is correct.
		published := h.closes()
		last := published[len(published)-1]
		_, err = h.tradePass(h.refusal(last.CommandID, acctA.String(), order1.String(), wire.CodeQuoteStale))
		require.NoError(t, err)
		h.clock.advance(300 * time.Millisecond)
		_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
		require.NoError(t, err)
	}
	require.Len(t, h.closes(), 3, "CLOSE_MAX_ATTEMPTS bounds the publishes for one close_id")

	// The third refusal exhausts the attempts, and the next pass holds: the
	// position is not abandoned, only waited on.
	_, err = h.tradePass(h.refusal(h.closes()[2].CommandID, acctA.String(), order1.String(), wire.CodeQuoteStale))
	require.NoError(t, err)
	h.clock.advance(1 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 3)

	p, ok := h.view.PendingFor(order1)
	require.True(t, ok)
	require.True(t, p.Exhausted)

	h.clock.advance(31 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 4)
	require.NotEqual(t, first.Payload.CloseID, h.closes()[3].Payload.CloseID,
		"a fresh close_id, so trading evaluates the position again rather than replaying the old refusal")
}

// An OK close is published after the position and balance change commit.
func TestCloseEventCreditsTheBalanceAndClearsTheClaim(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	first := h.closes()[0]

	h.db.snap.Orders = nil
	h.db.snap.Accounts[0].Balance = wire.FromInt(1050)
	h.db.snap.Accounts[0].Quota = wire.FromInt(1050)
	_, err = h.tradePass(h.okClose(first.CommandID, acctA.String(), order1.String(), "EURUSD", "50.0000000000"))
	require.NoError(t, err)

	a, ok := h.view.Account(acctA)
	require.True(t, ok)
	require.Empty(t, a.Positions)
	require.Equal(t, "1050.0000000000", a.Balance.StringFixed(10),
		"the committed balance is installed along with the order set")
	require.Zero(t, h.view.PendingCount())

	// Nothing left to decide, so nothing is published again.
	h.clock.advance(10 * time.Second)
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1)
}

// At-least-once delivery means the same event arrives more than once. Applying a
// balance delta twice would move an account nobody asked to move.
func TestDuplicateEventIsAppliedOnce(t *testing.T) {
	h := newHarness(t, repo.Snapshot{
		Accounts: []repo.AccountRow{{
			AccountID: acctA, Balance: decimal.RequireFromString("100"),
			Quota: decimal.RequireFromString("100"), Status: "ACTIVE",
		}},
	})
	h.view.Replace(h.db.snap)

	commandID := uuid.NewV7().String()
	update := broker.Message{
		Topic: "fx.trades",
		Key:   acctA.String(),
		Value: []byte(fmt.Sprintf(
			`{"schema_version":1,"command_id":%q,"command_type":"UPDATE_BALANCE",`+
				`"source":"GATEWAY","account_id":%q,"timestamp":%d,"status":"OK",`+
				`"data":{"account_id":%q,"balance_after":"250.0000000000","quota_after":"250.0000000000","delta":"150.0000000000"}}`,
			commandID, acctA.String(), h.clock.now().UnixNano(), acctA.String(),
		)),
	}

	h.db.snap.Accounts[0].Balance = wire.FromInt(250)
	h.db.snap.Accounts[0].Quota = wire.FromInt(250)
	_, err := h.tradePass(update)
	require.NoError(t, err)
	_, err = h.tradePass(update)
	require.NoError(t, err)

	a, _ := h.view.Account(acctA)
	require.Equal(t, "250.0000000000", a.Balance.StringFixed(10))
}

// A retained open cannot resurrect an absent account or position. When a new
// position really exists, its actual balance is read together with it.
func TestPlaceOrderEventRequiresCommittedPositionAndBalance(t *testing.T) {
	h := newHarness(t, repo.Snapshot{
		Accounts: []repo.AccountRow{{
			AccountID: acctA, Balance: decimal.RequireFromString("1000"),
			Quota: decimal.RequireFromString("1000"), Status: "ACTIVE",
		}},
	})
	h.view.Replace(h.db.snap)

	place := broker.Message{
		Topic: "fx.trades",
		Key:   acctB.String(),
		Value: []byte(fmt.Sprintf(
			`{"schema_version":1,"command_id":%q,"command_type":"PLACE_ORDER",`+
				`"source":"GATEWAY","account_id":%q,"timestamp":%d,"status":"OK",`+
				`"data":{"order_id":%q,"symbol":"EURUSD","side":"BUY","amount":10000,`+
				`"order_quote":"1.1000000000","margin":"1100.0000000000"}}`,
			uuid.NewV7().String(), acctB.String(), h.clock.now().UnixNano(), order1.String(),
		)),
	}
	_, err := h.tradePass(place)
	require.NoError(t, err)

	require.Nil(t, h.view.AccountOrNil(acctB), "stale opening after deletion cannot resurrect the row")

	_, err = h.quotePass(h.quote("EURUSD", "0.5000", "0.4999"))
	require.NoError(t, err)
	require.Empty(t, h.closes())
	b := breachedSnapshot(acctB, order1)
	h.db.snap.Accounts = append(h.db.snap.Accounts, b.Accounts...)
	h.db.snap.Orders = append(h.db.snap.Orders, b.Orders...)
	_, err = h.tradePass(place)
	require.NoError(t, err)
	require.Equal(t, "1000", h.view.AccountOrNil(acctB).Balance.String())
	require.Len(t, h.view.AccountOrNil(acctB).Positions, 1)
	require.Len(t, h.closes(), 1, "a real new position can be decided on the held price")
}

// A reconcile replaces the view with what the database says and re-decides the whole
// book, so an account no quote batch touched still gets decided.
func TestReconcileReplacesTheViewAndReDecidesEverything(t *testing.T) {
	h := newHarness(t, repo.Snapshot{
		Accounts: []repo.AccountRow{{
			AccountID: acctA, Balance: decimal.RequireFromString("1000"),
			Quota: decimal.RequireFromString("1000"), Status: "ACTIVE",
		}},
	})
	h.view.Replace(h.db.snap)

	// A price first, because a reconcile re-decides against whatever the cache
	// holds: an empty cache would make the pass below Unpriced rather than a
	// breach, which is a different thing worth testing on its own.
	_, err := h.quotePass(h.quote("EURUSD", "1.0550000000", "1.0549000000"))
	require.NoError(t, err)
	require.Empty(t, h.closes(), "the account holds nothing yet, so there is nothing to close")

	// A position this process learned from an event that the database does not
	// have: a place that was never durable, or an account an operator deleted.
	h.view.AddPosition(acctB, state.Position{
		OrderID: order2, Symbol: "EURUSD", Side: wire.SideBuy, Amount: 10000,
		Quote: decimal.RequireFromString("1.1"), Margin: decimal.RequireFromString("1100"),
	})
	require.Equal(t, 2, h.view.Count())

	h.db.snap = breachedSnapshot(acctA, order1)
	h.engine.requestSnapshot(t.Context())
	res := <-h.engine.snapshots
	h.engine.applySnapshot(t.Context(), res)

	require.Equal(t, 1, h.view.Count(), "a row the database no longer has leaves the view")
	require.Equal(t, 1, h.engine.Stats().Below)

	closes := h.closes()
	require.Len(t, closes, 1, "the reconcile re-decides without a quote batch arriving")
	require.Equal(t, acctA.String(), closes[0].Payload.AccountID)
	require.Equal(t, order1.String(), closes[0].Payload.OrderID)
}

// A failed reconcile keeps the view rather than emptying it: a database outage must
// not stop the price feed from deciding accounts this process already knows about.
func TestFailedReconcileKeepsTheView(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)
	h.db.err = errors.New("database is down")

	h.engine.requestSnapshot(t.Context())
	res := <-h.engine.snapshots
	h.engine.applySnapshot(t.Context(), res)

	require.Equal(t, 1, h.view.Count())
	a, ok := h.view.Account(acctA)
	require.True(t, ok)
	require.Len(t, a.Positions, 1)

	// Prices still decide, which is the point of keeping the view.
	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1)
	require.Empty(t, h.engine.Stats().Reason, "a pass that published is not reported as a failure")
}

// An empty book is a read that succeeded, so a reconcile replaces the view with nothing
// rather than holding the last one: accounts that no longer exist must stop being
// decided, and the phantom closes must not keep being published for them
// (docs/adr/fxts_risk/0011).
func TestEmptyBookReconcileEmptiesTheView(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1, "the breach decides before the reconcile arrives")

	h.db.snap = repo.Snapshot{}
	h.engine.requestSnapshot(t.Context())
	res := <-h.engine.snapshots
	require.NoError(t, res.err, "no rows is a successful read, not a failed one")
	h.engine.applySnapshot(t.Context(), res)

	require.Equal(t, 0, h.view.Count(), "a book with no accounts in it leaves nothing held")
	require.Equal(t, 0, h.engine.Stats().Accounts)
	require.Len(t, h.closes(), 1, "the reconcile publishes nothing more for an account that is gone")
}

// Drift is reported, never repaired: quota is derived state and this service has no
// write path. It never decides a close, so a drift cannot liquidate anything.
func TestReconcileReportsDriftWithoutActingOnIt(t *testing.T) {
	h := newHarness(t, repo.Snapshot{
		Accounts: []repo.AccountRow{{
			AccountID: acctA, Balance: decimal.RequireFromString("1000"),
			// quota says 900 while balance minus margin says 450.
			Quota: decimal.RequireFromString("900"), Status: "ACTIVE",
		}},
		Orders: []repo.OrderRow{
			{
				OrderID: order1, AccountID: acctA, Symbol: "EURUSD", Side: wire.SideBuy,
				Amount: 10000, Quote: decimal.RequireFromString("1.1"),
				Margin: decimal.RequireFromString("550"),
			},
		},
	})

	drift := h.view.Replace(h.db.snap)
	require.Len(t, drift, 1)
	require.Equal(t, acctA, drift[0].Account)
	require.Equal(t, "450.0000000000", drift[0].Expected.StringFixed(10))
	require.Equal(t, "900.0000000000", drift[0].Actual.StringFixed(10))

	// Margin Level is Equity over Used Margin, so quota is not in the arithmetic:
	// at a flat price the account is at 1000/1100 and stays open.
	_, err := h.quotePass(h.quote("EURUSD", "1.1000000000", "1.0999000000"))
	require.NoError(t, err)
	require.Empty(t, h.closes())
	require.Equal(t, 0, h.engine.Stats().Below)
}

// An Unpriced account is undecided rather than safe: no fresh price means no
// decision, in either direction.
func TestMissingQuoteDecidesNothing(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("GBPUSD", "1.3000", "1.2999"))
	require.NoError(t, err)
	require.Empty(t, h.closes())
	require.Zero(t, h.engine.Stats().Evaluated,
		"a price for a symbol nobody holds decides nothing")

	// The quote for the symbol the account actually holds decides it.
	_, err = h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1)
}

// A quote older than QuoteMaxAge is not a price, so a feed that falls behind stops
// deciding rather than liquidating against the last price it saw.
func TestStaleQuoteStopsDeciding(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	_, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.Len(t, h.closes(), 1)

	// The producer's clock, or its lag, has fallen behind ours: this batch is
	// newer than the one it replaces, so it is kept, and it is still too old to
	// decide with.
	h.clock.advance(2 * time.Second)
	_, err = h.quotePass(h.quoteAt("EURUSD", "1.055", "1.0549", h.clock.now().Add(-1500*time.Millisecond)))
	require.NoError(t, err)
	require.Equal(t, 1, h.cache.Held(), "the symbol is held, and unusable")
	require.Equal(t, 1, h.engine.Stats().Unpriced)
	require.Equal(t, 0, h.engine.Stats().Below, "a stale price decides nothing")
	require.Empty(t, h.closes()[1:], "nothing is asked for while the feed is behind")
}

// A batch stamped ahead of this process is dropped outright: an unreplacable quote
// would be a price that never moves, and every account holding that symbol would be
// decided against it forever.
func TestFutureQuoteBatchIsDropped(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	future := broker.Message{
		Topic: "fx.quotes",
		Key:   "EURUSD",
		Value: []byte(fmt.Sprintf(
			`{"timestamp":%d,"quotes":[{"symbol":"EURUSD","ask":"0.0100","bid":"0.0100"}]}`,
			h.clock.now().Add(30*time.Second).UnixNano(),
		)),
	}
	_, err := h.quotePass(future)
	require.NoError(t, err)
	require.Zero(t, h.cache.Held())
	require.Empty(t, h.closes())
}

// Coalescing means a burst of batches decides once, and the newest timestamp wins
// whichever order the partitions delivered them in.
func TestQuoteBurstCoalescesAndLastWins(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	older := broker.Message{
		Topic: "fx.quotes",
		Key:   "EURUSD",
		Value: []byte(fmt.Sprintf(
			`{"timestamp":%d,"quotes":[{"symbol":"EURUSD","ask":"1.2000","bid":"1.1999"}]}`,
			h.clock.now().Add(-200*time.Millisecond).UnixNano(),
		)),
	}
	newer := h.quote("EURUSD", "1.055", "1.0549")

	committed, err := h.quotePass(older, newer)
	require.NoError(t, err)
	require.True(t, committed)
	require.Equal(t, 1, h.cache.Held())
	require.Len(t, h.prod.batches, 1, "one pass, one evaluation, one burst")
	require.Len(t, h.closes(), 1, "the newer price decided, not the older one")

	q, ok := h.cache.Get("EURUSD")
	require.True(t, ok)
	require.Equal(t, "1.0550", q.Ask.StringFixed(4))
}

// A malformed quote batch is dropped like trading drops one, and the offsets still
// move: the next batch carries the same symbols, so re-reading a broken message
// gains nothing.
func TestMalformedQuoteBatchIsDroppedAndCommitted(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	bad := broker.Message{Topic: "fx.quotes", Key: "EURUSD", Value: []byte("{not json")}
	committed, err := h.quotePass(bad, h.quote("EURUSD", "1.055", "1.0549"))
	require.NoError(t, err)
	require.True(t, committed)
	require.Len(t, h.closes(), 1, "the good batch in the same job still decided")
}

// A misspelled `qoutes` field parses to an empty batch rather than an error, which
// is fxts_trading's behaviour and a hazard worth pinning: it looks like a quiet
// market, not a producer bug.
func TestMisspelledQuotesFieldYieldsAnEmptyBatch(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)

	typo := broker.Message{
		Topic: "fx.quotes",
		Key:   "EURUSD",
		Value: []byte(fmt.Sprintf(
			`{"timestamp":%d,"qoutes":[{"symbol":"EURUSD","ask":"1.055","bid":"1.0549"}]}`,
			h.clock.now().UnixNano(),
		)),
	}
	committed, err := h.quotePass(typo)
	require.NoError(t, err, "an unknown field is not an error, so the offsets move")
	require.True(t, committed)
	require.Zero(t, h.cache.Held())
	require.Empty(t, h.closes())
}

// Shutdown stops emitting closes. A SIGTERM must not leave a loop liquidating
// accounts, and leaving the offsets uncommitted is what makes the close happen
// after the restart rather than never.
func TestStoppingRefusesToPublishAndLeavesOffsetsUncommitted(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))
	h.view.Replace(h.db.snap)
	h.engine.StopQueued()

	committed, err := h.quotePass(h.quote("EURUSD", "1.055", "1.0549"))
	require.Error(t, err)
	require.False(t, committed)
	require.Empty(t, h.prod.batches)
	require.Equal(t, 1, h.view.PendingCount(), "the decision is kept, not discarded")
}

// A revoked partition asks for a reconcile rather than losing the accounts that
// came through it, because this service's state comes from the snapshot plus events
// and not from partition ownership. Two triggers coalesce into one: a rebalance that
// loses three partitions must not start three reads.
func TestReconcileTriggersCoalesce(t *testing.T) {
	h := newHarness(t, breachedSnapshot(acctA, order1))

	h.engine.TriggerReconcile()
	h.engine.TriggerReconcile()
	require.Equal(t, 1, len(h.engine.trigger), "a second trigger while one is pending adds nothing")

	h.engine.requestSnapshot(t.Context())
	res := <-h.engine.snapshots
	require.NoError(h.t, res.err)
	require.Equal(t, 1, h.db.calls)
	require.Len(h.t, res.snap.Accounts, 1)
}

// The quote queue is drop-oldest and never blocks: a superseded price is worth
// nothing, and a quote path that stalls would stall the decision loop. The batch it
// drops keeps its offsets, so the price it carried is read again by whoever owns the
// partition next.
func TestQuoteQueueIsDropOldest(t *testing.T) {
	prod := &fakeProducer{}
	e := New(Config{
		StopoutLevel:     decimal.RequireFromString("0.5"),
		QuoteMaxAge:      time.Second,
		SyncInterval:     60 * time.Second,
		CloseMaxAttempts: 3,
		ClosePendingTTL:  30 * time.Second,
		QuoteQueueMax:    1,
		TradeQueueMax:    1,
		TopicOrders:      "fx.orders",
	}, state.New(), quote.NewCache(), prod, &fakeDB{})

	now := time.Unix(1_700_000_000, 0)
	job := func(symbol string) broker.Job {
		return broker.Job{
			Topic:     "fx.quotes",
			Partition: 0,
			Msgs: []broker.Message{{
				Topic: "fx.quotes",
				Key:   symbol,
				Value: []byte(fmt.Sprintf(
					`{"timestamp":%d,"quotes":[{"symbol":%q,"ask":"1.1000","bid":"1.0999"}]}`,
					now.UnixNano(), symbol,
				)),
			}},
			Commit: func() error { return nil },
		}
	}

	errs := make(chan error, 2)
	go func() { errs <- e.QuoteHandler(context.Background(), job("EURUSD")) }()
	require.Eventually(t, func() bool { return len(e.quoteReqs) == 1 }, time.Second, 2*time.Millisecond)

	go func() { errs <- e.QuoteHandler(context.Background(), job("GBPUSD")) }()

	require.ErrorIs(t, <-errs, errDropped, "the superseded batch is discarded and left uncommitted")
	require.Equal(t, int64(1), e.dropped.Load())

	req := <-e.quoteReqs
	require.Len(t, req.job.Msgs, 1)
	require.Contains(t, string(req.job.Msgs[0].Value), "GBPUSD", "the newest price is the one kept")
	req.done <- nil
	require.NoError(t, <-errs)
}

func uniqueCommandIDs(closes []sent) []string {
	seen := make(map[string]bool, len(closes))
	var out []string
	for _, c := range closes {
		if !seen[c.CommandID] {
			seen[c.CommandID] = true
			out = append(out, c.CommandID)
		}
	}
	return out
}
