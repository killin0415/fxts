package stream

import (
	"context"
	"encoding/json"
	"errors"
	"fxts_gateway/internal/model"
	"strconv"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
)

var (
	testUser  = uuid.MustParse("11111111-1111-1111-1111-111111111111")
	testUserB = uuid.MustParse("55555555-5555-5555-5555-555555555555")
	accountA  = "22222222-2222-2222-2222-222222222222"
	accountB  = "33333333-3333-3333-3333-333333333333"
)

func testLimits() Limits {
	return Limits{
		MaxConnections:   100,
		MaxTradesPerUser: 4,
		SendQueueMax:     8,
		QuoteMaxAge:      time.Second,
		QuoteMaxSkew:     5 * time.Second,
	}
}

// feed hands the hub the Jobs a consumer would have handed it. The hub is the thing
// under test here, so the broker's reader goroutine is not needed: a test that had to
// run one would be testing franz-go rather than the fan-out.
func feed(t *testing.T, handler broker.Handler, topic string, values ...string) {
	t.Helper()

	msgs := make([]broker.Message, 0, len(values))
	for _, v := range values {
		msgs = append(msgs, broker.Message{Topic: topic, Value: []byte(v)})
	}
	if err := handler(context.Background(), broker.Job{Topic: topic, Msgs: msgs}); err != nil {
		t.Fatalf("handler: %v", err)
	}
}

// wireEvent is one fx.trades message. commandID is a uuid because the contract
// requires one: fxts_common/wire refuses an event whose idempotency key is not a
// uuid, so a test that invented its own labels would be testing a refusal.
func wireEvent(commandID uuid.UUID, accountID, commandType, status string, data string) string {
	fields := []string{
		`"schema_version":1`,
		`"command_id":` + strconv.Quote(commandID.String()),
		`"command_type":` + strconv.Quote(commandType),
		`"source":"API"`,
		`"account_id":` + strconv.Quote(accountID),
		`"timestamp":` + strconv.FormatInt(time.Now().UnixNano(), 10),
		`"status":` + strconv.Quote(status),
	}
	if data != "" {
		fields = append(fields, `"data":`+data)
	}
	out := "{"
	for i, f := range fields {
		if i > 0 {
			out += ","
		}
		out += f
	}
	return out + "}"
}

func wireBatch(at time.Time, quotes string) string {
	return `{"timestamp":` + strconv.FormatInt(at.UnixNano(), 10) + `,"quotes":[` + quotes + `]}`
}

// nextFrame reads one queued frame and decodes it. A queue that is empty is a
// fan-out failure, so this fails rather than waiting: nothing here blocks, so there
// is nothing to time out on.
func nextFrame(t *testing.T, c *Conn) map[string]any {
	t.Helper()

	var data []byte
	select {
	case data = <-c.Queue():
	default:
		t.Fatalf("no frame is waiting on a %s stream", c.Stream())
	}
	var frame map[string]any
	if err := json.Unmarshal(data, &frame); err != nil {
		t.Fatalf("queued frame is not JSON: %v (%s)", err, data)
	}
	return frame
}

// nothingQueued asserts the absence of a frame, which is how a leak is caught: the
// failure this hub can have is forwarding something it should not have.
func nothingQueued(t *testing.T, c *Conn) bool {
	t.Helper()

	select {
	case data := <-c.Queue():
		t.Errorf("unexpected frame on a %s stream: %s", c.Stream(), data)
		return false
	default:
		return true
	}
}

// TestFanOutRoutesByOwnership is the whole promise of the trade stream at the level
// below the socket: an event goes to the connections that own its account and to no
// other, and a quote stream is not filtered because there is nothing to filter.
func TestFanOutRoutesByOwnership(t *testing.T) {
	hub := NewHub(testLimits())

	mine, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open trades: %v", err)
	}
	theirs, err := hub.OpenTrades(testUserB, []string{accountB})
	if err != nil {
		t.Fatalf("open another user's trades: %v", err)
	}
	both, err := hub.OpenTrades(testUserB, []string{accountA, accountB})
	if err != nil {
		t.Fatalf("open a connection owning both: %v", err)
	}
	quotes, err := hub.OpenQuotes(testUser)
	if err != nil {
		t.Fatalf("open quotes: %v", err)
	}

	feed(t, hub.Trades, "fx.trades",
		wireEvent(uuid.NewV7(), accountA, "PLACE_ORDER", "OK", ""),
		wireEvent(uuid.NewV7(), accountB, "CLOSE_ORDER", "OK", ""),
	)

	if frame := nextFrame(t, mine); frame["account_id"] != accountA {
		t.Errorf("my stream got account_id %v, want %s", frame["account_id"], accountA)
	}
	if frame := nextFrame(t, theirs); frame["account_id"] != accountB {
		t.Errorf("the other stream got account_id %v, want %s", frame["account_id"], accountB)
	}
	if frame := nextFrame(t, both); frame["account_id"] != accountA {
		t.Errorf("a connection owning both got %v first, want %s", frame["account_id"], accountA)
	}
	if frame := nextFrame(t, both); frame["account_id"] != accountB {
		t.Errorf("a connection owning both got %v second, want %s", frame["account_id"], accountB)
	}

	nothingQueued(t, mine)
	nothingQueued(t, theirs)
	nothingQueued(t, quotes)
}

// TestOnlyTradeCommandsStream: an account command has no order in it, and a status
// this API does not know is not something to forward a caller into.
func TestOnlyTradeCommandsStream(t *testing.T) {
	hub := NewHub(testLimits())
	c, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	feed(t, hub.Trades, "fx.trades",
		wireEvent(uuid.NewV7(), accountA, "CREATE_ACCOUNT", "OK", ""),
		wireEvent(uuid.NewV7(), accountA, "PLACE_ORDER", "MAYBE", ""),
		wireEvent(uuid.NewV7(), accountA, "PLACE_ORDER", "OK", ""),
		`{"not":"an event"}`,
		wireEvent(uuid.NewV7(), "", "PLACE_ORDER", "OK", ""),
	)

	frame := nextFrame(t, c)
	if frame["command_id"] != nil {
		t.Errorf("frame carries the wire's command_id: %v", frame)
	}
	if frame["command_type"] != model.EventPlaceOrder || frame["status"] != model.EventOK {
		t.Errorf("frame = %v, want the one ok place order", frame)
	}
	nothingQueued(t, c)
}

// TestDuplicatesAreQuietedButAFailureThenAnOkIsNot: a redelivered event is the same
// numbers twice, so the second is noise; a failed event followed by an ok one for the
// same command_id is legal, and forwarding only the first would hide the truth.
func TestDuplicatesAreQuietedButAFailureThenAnOkIsNot(t *testing.T) {
	hub := NewHub(testLimits())
	c, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	replay := uuid.NewV7()
	feed(t, hub.Trades, "fx.trades",
		wireEvent(replay, accountA, "PLACE_ORDER", "FAILED", ""),
		wireEvent(replay, accountA, "PLACE_ORDER", "FAILED", ""),
		wireEvent(replay, accountA, "PLACE_ORDER", "OK", ""),
	)

	if frame := nextFrame(t, c); frame["status"] != model.EventFailed {
		t.Errorf("first frame = %v, want the failed event", frame)
	}
	if frame := nextFrame(t, c); frame["status"] != model.EventOK {
		t.Errorf("second frame = %v, want the ok event for the same command_id", frame)
	}
	nothingQueued(t, c)

	// The contract requires command_id, so an event without one is refused rather
	// than forwarded: this edge cannot quiet a replay of it, and it cannot tell a
	// caller which command it answers (docs/adr/fxts_gateway/0012).
	feed(t, hub.Trades, "fx.trades",
		wireEvent(uuid.Nil(), accountA, "PLACE_ORDER", "OK", ""),
	)
	nothingQueued(t, c)
}

// TestDedupeRingForgets: it is a buffer sized for a restart's burst, not a ledger.
// Forgetting an id means a much later duplicate is forwarded again, which is the
// honest failure of this design.
func TestDedupeRingForgets(t *testing.T) {
	limits := testLimits()
	// Nothing reads this connection in the test, so the queue has to hold the whole
	// burst: a queue that dropped frames here would fail the test for the wrong reason.
	limits.SendQueueMax = dedupeSlots + 8
	hub := NewHub(limits)
	c, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	forgotten := uuid.NewV7()
	feed(t, hub.Trades, "fx.trades", wireEvent(forgotten, accountA, "PLACE_ORDER", "OK", ""))
	nextFrame(t, c)

	filler := make([]string, 0, dedupeSlots)
	for range dedupeSlots {
		filler = append(filler, wireEvent(uuid.NewV7(), accountA, "PLACE_ORDER", "OK", ""))
	}
	feed(t, hub.Trades, "fx.trades", filler...)
	for range dedupeSlots {
		nextFrame(t, c)
	}

	feed(t, hub.Trades, "fx.trades", wireEvent(forgotten, accountA, "PLACE_ORDER", "OK", ""))
	if frame := nextFrame(t, c); frame["status"] != model.EventOK {
		t.Errorf("frame after the ring wrapped = %v, want the forgotten event forwarded again", frame)
	}
}

// TestSlowConnectionLosesItsOldestFramesAndSaysSo: the queue is what keeps a broker's
// reader from ever waiting on a client, so the cost of a client that stops reading is
// paid by that client and counted for the operator.
func TestSlowConnectionLosesItsOldestFramesAndSaysSo(t *testing.T) {
	limits := testLimits()
	limits.SendQueueMax = 2
	hub := NewHub(limits)
	c, err := hub.OpenQuotes(testUser)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	at := time.Now()
	feed(t, hub.Quotes, "fx.quotes",
		wireBatch(at, `{"symbol":"EURUSD","ask":"1.0000000000","bid":"0.9900000000"}`),
		wireBatch(at.Add(time.Millisecond), `{"symbol":"GBPUSD","ask":"1.2000000000","bid":"1.1900000000"}`),
		wireBatch(at.Add(2*time.Millisecond), `{"symbol":"USDJPY","ask":"150.0000000000","bid":"149.0000000000"}`),
	)

	if got := c.Dropped(); got != 1 {
		t.Errorf("dropped = %d, want 1", got)
	}
	// What a client that resumes finds is the two freshest batches, not the oldest.
	first := nextFrame(t, c)
	quotes, _ := first["quotes"].([]any)
	if len(quotes) != 1 || quotes[0].(map[string]any)["symbol"] != "GBPUSD" {
		t.Errorf("first queued frame = %v, want the second batch", first)
	}
	second := nextFrame(t, c)
	quotes, _ = second["quotes"].([]any)
	if len(quotes) != 1 || quotes[0].(map[string]any)["symbol"] != "USDJPY" {
		t.Errorf("second queued frame = %v, want the newest batch", second)
	}
}

// TestSnapshotKeepsTheNewerPriceAndOnlyFreshOnes: strictly newer wins and an equal
// stamp loses, which is fxts_trading's own merge rule — a redelivered batch must not
// read as a price move. A symbol older than the window is left out rather than shown
// as the current market.
func TestSnapshotKeepsTheNewerPriceAndOnlyFreshOnes(t *testing.T) {
	limits := testLimits()
	limits.QuoteMaxAge = 50 * time.Millisecond
	hub := NewHub(limits)

	now := time.Now()
	fresh := now.Add(-10 * time.Millisecond)
	stale := now.Add(-time.Hour)

	feed(t, hub.Quotes, "fx.quotes",
		wireBatch(stale, `{"symbol":"USDJPY","ask":"150.0000000000","bid":"149.0000000000"}`),
		// The same stamp twice for one symbol: the first price wins.
		wireBatch(fresh, `{"symbol":"EURUSD","ask":"1.0000000000","bid":"0.9900000000"}`),
		wireBatch(fresh, `{"symbol":"EURUSD","ask":"2.0000000000","bid":"1.9900000000"}`),
		// A strictly newer stamp for another symbol: the newer price wins.
		wireBatch(fresh, `{"symbol":"GBPUSD","ask":"1.2000000000","bid":"1.1900000000"}`),
		wireBatch(fresh.Add(time.Millisecond), `{"symbol":"GBPUSD","ask":"1.5000000000","bid":"1.4900000000"}`),
	)

	frame := hub.Snapshot(now)
	if len(frame.Quotes) != 2 {
		t.Fatalf("snapshot = %v, want the two fresh symbols and not the aged-out one", frame.Quotes)
	}
	if frame.Quotes[0].Symbol != "EURUSD" || frame.Quotes[1].Symbol != "GBPUSD" {
		t.Errorf("snapshot symbols = %v, want EURUSD then GBPUSD: a snapshot is ordered", frame.Quotes)
	}
	// The tie kept the price this process saw first, so a redelivered batch does not
	// read as a price move; the strictly newer one replaced what it had.
	if frame.Quotes[0].Ask != "1.0000000000" {
		t.Errorf("EURUSD ask = %q, want the first price of a tie", frame.Quotes[0].Ask)
	}
	if frame.Quotes[1].Ask != "1.5000000000" || frame.Quotes[1].Bid != "1.4900000000" {
		t.Errorf("GBPUSD = %v, want the strictly newer price", frame.Quotes[1])
	}
	if !frame.Quotes[1].Timestamp.Equal(fresh.Add(time.Millisecond)) {
		t.Errorf("GBPUSD timestamp = %v, want the batch that won", frame.Quotes[1].Timestamp)
	}
}

// TestFutureStampedBatchIsNotBroadcast: a batch the gateway cannot trust is not sent
// and not kept, because a price it will not hold in the snapshot would be contradicted
// by the next batch.
func TestFutureStampedBatchIsNotBroadcast(t *testing.T) {
	hub := NewHub(testLimits())
	c, err := hub.OpenQuotes(testUser)
	if err != nil {
		t.Fatalf("open: %v", err)
	}

	feed(t, hub.Quotes, "fx.quotes",
		wireBatch(time.Now().Add(time.Minute), `{"symbol":"EURUSD","ask":"1.0000000000","bid":"0.9900000000"}`),
		wireBatch(time.Now(), `{"symbol":"EURUSD","ask":"not a price","bid":"0.9900000000"}`),
	)

	nothingQueued(t, c)
	if frame := hub.Snapshot(time.Now()); len(frame.Quotes) != 0 {
		t.Errorf("snapshot = %v, want nothing: neither batch was usable", frame.Quotes)
	}
}

// TestPauseAndResumeSayEachOutageOnce: a client told on every retry attempt reads a
// status frame as noise, so the pause is said once and the resume only when there was
// a pause to undo.
func TestPauseAndResumeSayEachOutageOnce(t *testing.T) {
	hub := NewHub(testLimits())
	trades, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open trades: %v", err)
	}
	quotes, err := hub.OpenQuotes(testUser)
	if err != nil {
		t.Fatalf("open quotes: %v", err)
	}

	hub.Resume(model.StreamTrades)
	nothingQueued(t, trades) // never paused, so there is nothing to announce

	hub.Pause(model.StreamTrades)
	hub.Pause(model.StreamTrades)
	frame := nextFrame(t, trades)
	if frame["reason"] != model.ReasonStreamPaused || frame["stream"] != model.StreamTrades {
		t.Errorf("pause frame = %v", frame)
	}
	nothingQueued(t, trades)

	hub.Resume(model.StreamTrades)
	frame = nextFrame(t, trades)
	if frame["reason"] != model.ReasonStreamResumed {
		t.Errorf("resume frame = %v", frame)
	}
	nothingQueued(t, trades)
	nothingQueued(t, quotes) // the other stream is unaffected
}

// TestLimitsAndSlots: the two ceilings refuse at the moment a connection asks to
// register, and leaving gives the slot back — otherwise a gateway fills up on clients
// that are gone.
func TestLimitsAndSlots(t *testing.T) {
	limits := testLimits()
	limits.MaxConnections = 2
	limits.MaxTradesPerUser = 1
	hub := NewHub(limits)

	first, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := hub.OpenTrades(testUser, []string{accountA}); !errors.Is(err, ErrUserLimit) {
		t.Errorf("a second trade stream for the same user = %v, want ErrUserLimit", err)
	}
	if _, err := hub.OpenQuotes(testUserB); err != nil {
		t.Errorf("a quote stream is not limited per user: %v", err)
	}
	if _, err := hub.OpenQuotes(testUserB); !errors.Is(err, ErrLimit) {
		t.Errorf("a third connection = %v, want ErrLimit", err)
	}

	if trades, quotes := hub.Counts(); trades != 1 || quotes != 1 {
		t.Errorf("counts = %d, %d; want 1, 1", trades, quotes)
	}

	hub.Close(first)
	if trades, quotes := hub.Counts(); trades != 0 || quotes != 1 {
		t.Errorf("after Close, counts = %d, %d; want 0, 1", trades, quotes)
	}
	if _, err := hub.OpenTrades(testUser, []string{accountA}); err != nil {
		t.Errorf("the slot was not given back: %v", err)
	}
}

// TestShutdownEndsEveryStreamAndRefusesMore: SIGTERM has to become a close frame each
// caller can read inside the drain window, and an upgrade after that is a refusal with
// a reason rather than a socket that opens onto nothing.
func TestShutdownEndsEveryStreamAndRefusesMore(t *testing.T) {
	hub := NewHub(testLimits())
	trades, err := hub.OpenTrades(testUser, []string{accountA})
	if err != nil {
		t.Fatalf("open trades: %v", err)
	}
	quotes, err := hub.OpenQuotes(testUserB)
	if err != nil {
		t.Fatalf("open quotes: %v", err)
	}

	// A connection's loop is what calls Close, which is what the WaitGroup is
	// waiting on; the test stands in for that loop.
	for _, c := range []*Conn{trades, quotes} {
		go func(c *Conn) {
			<-c.Done()
			hub.Close(c)
		}(c)
	}

	if err := hub.Shutdown(context.Background()); err != nil {
		t.Fatalf("shutdown: %v", err)
	}
	if trades, quotes := hub.Counts(); trades != 0 || quotes != 0 {
		t.Errorf("after shutdown, counts = %d, %d; want 0, 0", trades, quotes)
	}
	if _, err := hub.OpenQuotes(testUser); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("an upgrade after shutdown = %v, want ErrShuttingDown", err)
	}
	if _, err := hub.OpenTrades(testUser, []string{accountA}); !errors.Is(err, ErrShuttingDown) {
		t.Errorf("a trade upgrade after shutdown = %v, want ErrShuttingDown", err)
	}
}

// TestShutdownIsBoundedByTheDeadline: a connection whose loop will not finish is a
// dead socket, and waiting on it would push the process past the drain window.
func TestShutdownIsBoundedByTheDeadline(t *testing.T) {
	hub := NewHub(testLimits())
	if _, err := hub.OpenQuotes(testUser); err != nil {
		t.Fatalf("open: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
	defer cancel()
	if err := hub.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("shutdown with a loop that never returns = %v, want the deadline", err)
	}
}

// TestAckHappensWhateverTheMessagesDid: the hub's answer to an undecodable message is
// to log it and move on, and the message is acknowledged either way — keeping it
// unacknowledged would hand the same unusable bytes back forever.
func TestAckHappensWhateverTheMessagesDid(t *testing.T) {
	hub := NewHub(testLimits())
	if _, err := hub.OpenQuotes(testUser); err != nil {
		t.Fatalf("open: %v", err)
	}

	commits := 0
	failing := errors.New("the broker refused the acknowledgment")
	job := broker.Job{
		Topic: "fx.quotes",
		Msgs:  []broker.Message{{Topic: "fx.quotes", Value: []byte("garbage")}},
		Commit: func() error {
			commits++
			return failing
		},
	}
	if err := hub.Quotes(context.Background(), job); err != nil {
		t.Errorf("a failed acknowledgment should not fail the handler: %v", err)
	}
	if commits != 1 {
		t.Errorf("acknowledgments = %d, want 1", commits)
	}
}

func TestTradeLifecycleTracksConnectionsNotAccounts(t *testing.T) {
	h := NewHub(testLimits())
	empty, err := h.OpenTrades(testUser, nil)
	if err != nil {
		t.Fatal(err)
	}
	many, err := h.OpenTrades(testUserB, []string{accountA, accountB})
	if err != nil {
		t.Fatal(err)
	}
	for _, notify := range []func(string){h.Pause, h.Resume} {
		notify(model.StreamTrades)
		for _, c := range []*Conn{empty, many} {
			if got := len(c.Queue()); got != 1 {
				t.Errorf("status frames = %d, want one", got)
			}
			for len(c.Queue()) > 0 {
				<-c.Queue()
			}
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_ = h.Shutdown(ctx)
	for _, c := range []*Conn{empty, many} {
		select {
		case <-c.Done():
		default:
			t.Error("connection missed shutdown")
		}
		h.Close(c)
	}
}

func TestNewStreamsKnowIfTheFeedIsPaused(t *testing.T) {
	h := NewHub(testLimits())
	h.Pause(model.StreamTrades)
	h.Pause(model.StreamQuotes)
	trade, err := h.OpenTrades(testUser, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close(trade)
	quote, _, err := h.OpenQuoteSnapshot(testUser)
	if err != nil {
		t.Fatal(err)
	}
	defer h.Close(quote)
	for _, c := range []*Conn{trade, quote} {
		if got := nextFrame(t, c)["reason"]; got != model.ReasonStreamPaused {
			t.Errorf("opening status: %v", got)
		}
	}
}
