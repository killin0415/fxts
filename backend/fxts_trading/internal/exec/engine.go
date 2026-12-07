// Package exec turns decoded commands into database work: it prepares items,
// batches them per partition worker, applies them transactionally, drains a
// rolled-back batch one item at a time, and publishes the resulting status
// events.
//
// The whole point of this package is that a batch is an optimization, not a
// semantic. One transaction resolves a run of commands, and it answers each command
// it refuses on its own; a transaction that cannot resolve itself at all is rolled
// back and every command in it is replayed individually, in the order it arrived, so
// per-account event ordering survives the failure.
//
// The item it prepares and the outcome it reads are model's, not this package's:
// the engine and the repository share them, so neither has to import the other.
package exec

import (
	"context"
	"errors"
	"math/rand"
	"sync/atomic"
	"time"

	"fxts_trading/internal/metrics"
	"fxts_trading/internal/model"
	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Engine is one partition worker: it validates and prices incoming commands,
// batches them, applies them transactionally, publishes status events, and
// acknowledges exactly the messages whose work is durable.
//
// One Engine per assigned Kafka partition, one per Pulsar subscription. A blocked
// Handle stops that partition's polling without touching any other partition, and
// a batch that has to drain stops intake for its own partition only.
type Engine struct {
	Applier  Applier
	Producer broker.Producer
	Quotes   *quote.Cache

	// Topic is the command topic this engine serves. Poison messages go to
	// <Topic>.dlq.
	Topic  string
	Trades string

	MaxMsgs     int
	MaxAge      time.Duration
	Retries     int
	TxTimeout   time.Duration
	QuoteMaxAge time.Duration
	CmdMaxAge   time.Duration
	CmdMaxSkew  time.Duration

	// ShutdownBudget is how long the engine gets to finish what it has already
	// read after intake stops. Work we acknowledged nothing for is left for the
	// next owner of the partition; work we read must still be answered.
	ShutdownBudget time.Duration

	queue chan unit
}

// NewEngine returns an engine with its queue sized at ten batches of headroom:
// enough that one slow transaction does not stall the poller immediately, small
// enough that a stalled partition cannot hoard work.
func NewEngine(e Engine) *Engine {
	cap := 10 * e.MaxMsgs
	if cap <= 0 {
		cap = 1000
	}
	e.queue = make(chan unit, cap)
	return &e
}

// Handle is the broker.Handler for this engine. It blocks when the queue is full,
// which is the backpressure path: the broker stops fetching this partition and lag
// grows instead of memory.
func (e *Engine) Handle(ctx context.Context, b broker.Job) error {
	j := &job{b: b, left: int32(len(b.Msgs))}
	for _, m := range b.Msgs {
		item, immediate, poison := e.prepare(m)
		switch {
		case poison != nil:
			e.deadLetter(ctx, m, *poison)
			e.resolve(ctx, j)
		case immediate != nil:
			e.publish(ctx, []wire.Event{*immediate})
			e.resolve(ctx, j)
		default:
			select {
			case e.queue <- unit{item: item, job: j}:
			case <-ctx.Done():
				// Everything unresolved in this job stays unacked; whoever owns the
				// partition next gets it.
				return ctx.Err()
			}
		}
		metrics.QueueDepth.WithLabelValues(b.Topic).Set(float64(len(e.queue)))
	}
	return nil
}

// Run flushes batches until ctx is cancelled, then finishes what it has already
// read under a budget of its own.
//
// A batch runs on a context detached from ctx, because cancelling the process must
// not abort a transaction that could still commit: the alternative is answering
// every command in it FAILED for a reason the sender cannot act on. TxTimeout
// bounds each attempt, so a wedged database cannot make a flush last forever.
// Work still outstanding when the budget runs out stays unacknowledged, so the
// next owner of the partition reads it again.
func (e *Engine) Run(ctx context.Context) error {
	batch := make([]unit, 0, e.MaxMsgs)
	var oldest time.Time
	timer := time.NewTimer(e.MaxAge)
	defer timer.Stop()

	budget := e.ShutdownBudget
	if budget <= 0 {
		budget = defaultShutdownBudget
	}

	// stranded counts messages a flush could not acknowledge. They are gone from
	// the batch but still unread by anyone, which is what the shutdown warning
	// reports.
	var stranded int

	// flush applies the batch under a deadline of its own and reports whether the
	// messages in it were acknowledged.
	flush := func(within time.Duration) bool {
		if len(batch) == 0 {
			return true
		}
		metrics.BatchSize.Observe(float64(len(batch)))
		if !oldest.IsZero() {
			metrics.BatchAge.Observe(time.Since(oldest).Seconds())
		}

		at, cancel := context.WithTimeout(context.Background(), within)
		defer cancel()

		acknowledged := e.flush(at, batch)
		if !acknowledged {
			stranded += len(batch)
		}

		batch = batch[:0]
		oldest = time.Time{}
		metrics.QueueDepth.WithLabelValues(e.Topic).Set(float64(len(e.queue)))
		return acknowledged
	}

	flushLive := func() error {
		if flush(budget) {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// No later poll can safely acknowledge this gap. Ending the
		// consumer session releases the records for broker redelivery.
		return context.DeadlineExceeded
	}

	for {
		select {
		case u := <-e.queue:
			if len(batch) == 0 {
				oldest = time.Now()
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(e.MaxAge)
			}
			batch = append(batch, u)
			if len(batch) >= e.MaxMsgs {
				if err := flushLive(); err != nil {
					return err
				}
			}
		case <-timer.C:
			if err := flushLive(); err != nil {
				return err
			}
			timer.Reset(e.MaxAge)
		case <-ctx.Done():
			// Intake stopped. Answer everything already read, spending the budget
			// as it goes, and stop the moment there is no budget left.
			left := budget
			for {
				if len(batch) == 0 {
					for len(e.queue) > 0 && len(batch) < e.MaxMsgs {
						batch = append(batch, <-e.queue)
					}
					if len(batch) == 0 {
						return ctx.Err()
					}
				}
				if left <= 0 {
					break
				}
				started := time.Now()
				acknowledged := flush(left)
				left -= time.Since(started)
				if !acknowledged {
					break
				}
			}
			logger.L.Warn("shutdown budget exhausted, leaving work unacknowledged",
				"topic", e.Topic, "items", stranded+len(batch)+len(e.queue))
			return ctx.Err()
		}
	}
}

// defaultShutdownBudget is how long a worker gets to answer commands it has
// already read once intake stops. It is the same window the process gives itself,
// so a worker cannot be the thing that makes the process get SIGKILLed.
const defaultShutdownBudget = 10 * time.Second

// prepare validates a message and returns either a ready-to-apply item, an
// immediate rejection event, or a dead-letter reason.
func (e *Engine) prepare(m broker.Message) (model.Item, *wire.Event, *wire.Reject) {
	now := time.Now()
	// Without a broker timestamp there is no honest start for the latency
	// histogram, so arrival time stands in.
	published := m.PublishTime
	if published.IsZero() {
		published = now
	}

	cmd, err := wire.ParseEnvelope(m.Value)
	if err != nil {
		// VALIDATION means unparseable: we cannot even name the command, so there
		// is nothing to answer, and it goes to the DLQ. UNKNOWN_COMMAND is not a
		// client error — the sender may be newer than we are — so echoing a
		// rejection downstream would teach a wrong lesson. Both are dead-lettered.
		r := asReject(err)
		return model.Item{}, nil, &r
	}

	// RecvAt is this instant: prepare runs synchronously inside Handle, so `now` is
	// the moment the broker handed us this message, which is what a row's recv_at is
	// meant to record.
	item := model.Item{
		Command:   cmd,
		Kind:      model.KindForCommand(cmd.CommandType),
		Published: published,
		RecvAt:    now,
	}

	if err := cmd.CheckAge(e.CmdMaxAge, e.CmdMaxSkew, now); err != nil {
		// The payload may be unreadable, so the event may not know the account.
		return e.reject(item, asReject(err))
	}

	switch item.Kind {
	case model.KindPlace:
		p, err := wire.ParsePlaceOrder(cmd.Payload)
		if err != nil {
			return e.reject(item, asReject(err))
		}
		item.Account, item.OrderID = p.AccountID, p.OrderID
		item.UserID, item.Symbol, item.Side, item.Amount = p.UserID, p.Symbol, p.Side, p.Amount

		q, err := e.quoteAt(item.Symbol, now)
		if err != nil {
			r := asReject(err)
			item.PriceReject = &r
		} else {
			item.Price = wire.Scale10(p.OpenPrice(q)) // the price the order row can store
			item.Margin = p.Margin(item.Price)
		}
		// Nothing here decides whether the order is affordable. Quota lives in one
		// row, and only the transaction that reads it can answer for it — a second
		// copy of that number in memory would be a second source of truth that can
		// disagree with the first. See docs/adr/fxts_trading/0010.
		return item, nil, nil

	case model.KindClose:
		p, err := wire.ParseCloseOrder(cmd.Payload)
		if err != nil {
			return e.reject(item, asReject(err))
		}
		item.Account, item.CloseID, item.OrderID = p.AccountID, p.CloseID, p.OrderID
		// Authorization: only the risk engine may close a position its user did
		// not ask to close. Checked after the payload so the rejection can name
		// the account.
		if cmd.CommandType == wire.ForceClose && cmd.Source != wire.SourceRiskEngine {
			return e.reject(item, wire.Rejectf(wire.CodeValidation,
				"FORCE_CLOSE requires source %s, got %q", wire.SourceRiskEngine, cmd.Source))
		}
		// No quote check here: a close payload carries only order_id, and the
		// symbol — hence the price — lives on the order row. The transaction reads
		// the row and asks for the quote at that moment, so an order on an
		// unquoted symbol is refused per item, with the price the batch actually
		// had.
		return item, nil, nil

	case model.KindCreate:
		p, err := wire.ParseCreateAccount(cmd.Payload)
		if err != nil {
			return e.reject(item, asReject(err))
		}
		item.Account, item.UserID, item.Balance = p.AccountID, p.UserID, p.Balance.Money
		return item, nil, nil

	case model.KindUpdate:
		p, err := wire.ParseUpdateBalance(cmd.Payload)
		if err != nil {
			return e.reject(item, asReject(err))
		}
		item.Account, item.UserID, item.Delta = p.AccountID, p.UserID, p.Delta.Money
		return item, nil, nil

	case model.KindDelete:
		p, err := wire.ParseDeleteAccount(cmd.Payload)
		if err != nil {
			return e.reject(item, asReject(err))
		}
		item.Account, item.UserID = p.AccountID, p.UserID
		return item, nil, nil
	}

	r := wire.Rejectf(wire.CodeUnknownCommand, "unhandled command_type %q", cmd.CommandType)
	return model.Item{}, nil, &r
}

// quoteAt is the freshness rule: the newest quote we hold must not be older than
// QuoteMaxAge. It is also what the repository calls mid-transaction for a close.
//
// A failed lookup is not an answer, so it is not counted here. One refused command is
// counted once, where its fx.trades event is built: a close can be priced at
// validation, again inside the transaction, and again on the drain, and a counter
// that rose with each attempt would make fxts_trading_rejections_total read as
// several refusals for one command.
func (e *Engine) quoteAt(symbol string, now time.Time) (wire.Quote, error) {
	q, ok := e.Quotes.Get(symbol)
	if !ok {
		return wire.Quote{}, wire.Rejectf(wire.CodeNoQuote, "no quote for %s", symbol)
	}
	if age := now.Sub(time.Unix(0, q.Timestamp)); age > e.QuoteMaxAge {
		return wire.Quote{}, wire.Rejectf(wire.CodeQuoteStale,
			"quote for %s is %s old", symbol, age.Round(time.Millisecond))
	}
	return q, nil
}

// QuoteAt returns the freshness-checked lookup for one flush. The timestamp is
// fixed at the start of the flush so every item in a batch is priced against the
// same notion of "now".
func (e *Engine) QuoteAt(now time.Time) model.QuoteAt {
	return func(symbol string, _ time.Time) (wire.Quote, error) {
		return e.quoteAt(symbol, now)
	}
}

func (e *Engine) reject(item model.Item, r wire.Reject) (model.Item, *wire.Event, *wire.Reject) {
	metrics.ObserveReject(r.Code)
	// A rejection carries no data block, so building its event cannot fail. The
	// error is handled rather than ignored because a failure here is a bug in the
	// contract, and losing an answer silently would be the worse way to meet it.
	ev, err := outcomeEvent(model.Outcome{Item: item, Status: wire.StatusRejected, Code: r.Code, Err: r})
	if err != nil {
		// We cannot answer this command, so it goes to the DLQ with the code that
		// refused it rather than being enqueued as work we already refused or
		// dropped without a trace.
		logger.L.Error("rejection event could not be built, dead-lettering instead",
			"command_id", item.Command.CommandID, "code", string(r.Code), "err", err)
		return model.Item{}, nil, &r
	}
	return item, &ev, nil
}

// flush resolves a batch: places first, then closes, then account commands, each
// in its own transaction. Ordering places before closes matters — a close whose
// order was created in the same batch has to be able to see it.
func (e *Engine) flush(ctx context.Context, batch []unit) bool {
	var places, closes, accounts []model.Item
	for _, u := range batch {
		switch u.item.Kind {
		case model.KindPlace:
			places = append(places, u.item)
		case model.KindClose:
			closes = append(closes, u.item)
		default:
			accounts = append(accounts, u.item)
		}
	}

	at := e.QuoteAt(time.Now())
	var outcomes []model.Outcome
	if len(places) > 0 {
		outcomes = append(outcomes, e.runGroup(ctx, places, func(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
			return e.Applier.ApplyPlace(ctx, items)
		})...)
	}
	if len(closes) > 0 {
		outcomes = append(outcomes, e.runGroup(ctx, closes, func(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
			return e.Applier.ApplyClose(ctx, items, at)
		})...)
	}
	if len(accounts) > 0 {
		outcomes = append(outcomes, e.runGroup(ctx, accounts, func(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
			return e.Applier.ApplyAccount(ctx, items)
		})...)
	}

	// The answer is the only thing a caller still wants from a batch that blew its
	// budget, so it gets a short window of its own rather than an expired context.
	pubCtx := ctx
	if pubCtx.Err() != nil {
		var cancel context.CancelFunc
		pubCtx, cancel = context.WithTimeout(context.Background(), answerGrace)
		defer cancel()
	}
	e.publishOutcomes(pubCtx, outcomes)

	if ctx.Err() != nil {
		// The batch ran out of the budget it was given, so nothing in it is
		// acknowledged: the messages are still unacknowledged and whoever reads
		// them next answers them.
		logger.L.Warn("flush out of budget, messages left unacknowledged",
			"topic", e.Topic, "items", len(batch), "err", ctx.Err())
		return false
	}
	for _, u := range batch {
		e.resolve(ctx, u.job)
	}
	return true
}

// answerGrace is how long an event is given to reach fx.trades after the work
// behind it has already run out of time.
const answerGrace = 2 * time.Second

// runGroup applies a group in one transaction, retrying infrastructure errors and
// falling back to the one-by-one drain when the batch is rolled back.
func (e *Engine) runGroup(ctx context.Context, items []model.Item, apply func(context.Context, []model.Item) ([]model.Outcome, error)) []model.Outcome {
	start := time.Now()
	var lastErr error
	for attempt := 0; attempt < e.Retries; attempt++ {
		tctx, cancel := context.WithTimeout(ctx, e.TxTimeout)
		outcomes, err := apply(tctx, items)
		cancel()
		if err == nil {
			metrics.TxDuration.Observe(time.Since(start).Seconds())
			return outcomes
		}
		lastErr = err
		if errors.Is(err, model.ErrRollback) {
			// The batch could not resolve itself: a guard disagreed with what the
			// read said, or a write collided with another worker. Re-running the
			// same transaction cannot settle either — the drain answers each item
			// on its own.
			break
		}
		if !IsInfra(err) {
			break
		}
		if attempt == e.Retries-1 {
			break
		}
		metrics.InfraRetries.Inc()
		if !sleepCtx(ctx, backoff(attempt)) {
			return failedAll(items, err)
		}
	}

	logger.L.Warn("batch rolled back", "topic", e.Topic, "size", len(items), "err", lastErr)
	metrics.BatchRollbacks.Inc()
	return e.drain(ctx, items)
}

// drain replays a rolled-back batch one item at a time, in arrival order, so a
// per-account command sequence keeps its order in fx.trades even after a rollback.
func (e *Engine) drain(ctx context.Context, items []model.Item) []model.Outcome {
	metrics.DrainItems.Add(float64(len(items)))
	at := e.QuoteAt(time.Now())
	out := make([]model.Outcome, 0, len(items))
	for _, item := range items {
		out = append(out, e.drainOne(ctx, item, at))
	}
	return out
}

func (e *Engine) drainOne(ctx context.Context, item model.Item, at model.QuoteAt) model.Outcome {
	var lastErr error
	for attempt := 0; attempt < e.Retries; attempt++ {
		tctx, cancel := context.WithTimeout(ctx, e.TxTimeout)
		o, err := e.Applier.ApplyOne(tctx, item, at)
		cancel()
		if err == nil {
			return o
		}
		lastErr = err
		if !IsInfra(err) {
			return model.Failed(item, err)
		}
		if attempt == e.Retries-1 {
			break
		}
		metrics.InfraRetries.Inc()
		if !sleepCtx(ctx, backoff(attempt)) {
			return model.Failed(item, err)
		}
	}
	metrics.InfraFailures.Inc()
	return model.Failed(item, lastErr)
}

func failedAll(items []model.Item, err error) []model.Outcome {
	out := make([]model.Outcome, 0, len(items))
	for _, item := range items {
		out = append(out, model.Failed(item, err))
	}
	return out
}

func (e *Engine) publishOutcomes(ctx context.Context, outcomes []model.Outcome) {
	events := make([]wire.Event, 0, len(outcomes))
	for _, o := range outcomes {
		switch o.Status {
		case wire.StatusOK:
			metrics.ObserveAccept(o.Item.Command.CommandType)
			// The SLO is written against this number: broker publish time to the
			// answer, which includes queue lag no in-process timer can show.
			metrics.CommandLatency.Observe(time.Since(o.Item.Published).Seconds())
		case wire.StatusRejected:
			metrics.ObserveReject(o.Code)
		}
		ev, err := outcomeEvent(o)
		if err != nil {
			// The command's row is durable in Postgres, so an answer that cannot be
			// encoded is a lost notification rather than a lost command: a reader
			// recovers it from the database. This is the one place it can happen —
			// only an OK event carries a data block to encode.
			logger.L.Error("event could not be built, answer dropped",
				"command_id", o.Item.Command.CommandID, "status", string(o.Status), "err", err)
			metrics.ProduceFailures.Inc()
			continue
		}
		events = append(events, ev)
	}
	e.publish(ctx, events)
}

// eventKey is the partition-routing key of an event: the account it belongs to, so
// one account's answers arrive in order. An event that could name no account has no
// key, which routes it however the transport chooses — those events are rejections of
// a payload too broken to read, whose ordering has no meaning.
func eventKey(ev wire.Event) string {
	if ev.AccountID == nil {
		return ""
	}
	return ev.AccountID.String()
}

// publish sends every event once. A failure is logged and counted, never retried:
// the row in Postgres is the durable record, so a consumer can always recover the
// outcome by reading the database.
func (e *Engine) publish(ctx context.Context, events []wire.Event) {
	if len(events) == 0 {
		return
	}
	msgs := make([]broker.Message, 0, len(events))
	for _, ev := range events {
		value, err := ev.Marshal()
		if err != nil {
			logger.L.Error("event could not be encoded, answer dropped",
				"command_id", ev.CommandID, "status", string(ev.Status), "err", err)
			metrics.ProduceFailures.Inc()
			continue
		}
		msgs = append(msgs, broker.Message{
			Topic:   e.Trades,
			Key:     eventKey(ev),
			Value:   value,
			Headers: map[string]string{"command_id": ev.CommandID.String()},
		})
	}
	if len(msgs) == 0 {
		return
	}
	if err := e.Producer.Produce(ctx, msgs); err != nil {
		metrics.ProduceFailures.Add(float64(len(msgs)))
		logger.L.Error("produce failed, events dropped",
			"topic", e.Trades, "count", len(msgs), "err", err)
	}
}

// deadLetter parks a poison message on <Topic>.dlq.
func (e *Engine) deadLetter(ctx context.Context, m broker.Message, r wire.Reject) {
	DeadLetter(ctx, e.Producer, m, r)
}

// DeadLetter parks a poison message on <Topic>.dlq. The message is acked either
// way: a partition must never stall on garbage, and if the DLQ publish itself
// fails the payload is logged rather than retried forever.
//
// It is exported so the quote consumer can use the same path as the command
// engines without going through an Engine.
func DeadLetter(ctx context.Context, p broker.Producer, m broker.Message, r wire.Reject) {
	err := p.Produce(ctx, []broker.Message{{
		Topic: m.Topic + ".dlq",
		Key:   m.Key,
		Value: m.Value,
		Headers: map[string]string{
			"error_code":   string(r.Code),
			"error":        r.Message,
			"source_topic": m.Topic,
		},
	}})
	if err != nil {
		logger.L.Error("dead-letter publish failed, message dropped",
			"topic", m.Topic, "code", string(r.Code), "key", m.Key, "err", err)
		return
	}
	metrics.DLQPublished.WithLabelValues(m.Topic).Inc()
	logger.L.Warn("dead-lettered", "topic", m.Topic, "code", string(r.Code), "key", m.Key)
}

// resolve decrements a job's outstanding count and acknowledges it once everything
// in the job is durable. Commit happens after the transaction committed, so a
// crash in between replays the batch and the natural keys absorb the duplicates.
func (e *Engine) resolve(ctx context.Context, j *job) {
	if atomic.AddInt32(&j.left, -1) != 0 {
		return
	}
	if err := j.b.Commit(); err != nil {
		logger.L.Warn("commit failed, messages will be redelivered",
			"topic", j.b.Topic, "partition", j.b.Partition, "count", len(j.b.Msgs), "err", err)
	}
}

func asReject(err error) wire.Reject {
	var r wire.Reject
	if errors.As(err, &r) {
		return r
	}
	return wire.Reject{Code: wire.CodeValidation, Message: err.Error()}
}

// outcomeEvent renders an outcome as an fx.trades event. Rejections and failures
// carry no data block: the error_code is the answer. Only an OK event can fail to
// build, because its data block is the one part of it that has to be encoded.
func outcomeEvent(o model.Outcome) (wire.Event, error) {
	at := time.Now()
	switch o.Status {
	case wire.StatusOK:
		return wire.NewEvent(o.Item.Command, o.Item.Account, at, o.Data)
	case wire.StatusRejected:
		r := wire.Reject{Code: o.Code}
		if o.Err != nil {
			r.Message = o.Err.Error()
		}
		return wire.RejectedEvent(o.Item.Command, o.Item.Account, at, r)
	default:
		return wire.FailedEvent(o.Item.Command, o.Item.Account, at, o.Err)
	}
}

// backoff is exponential with jitter: ~7ms, ~15ms, ~30ms … capped near 375ms.
func backoff(attempt int) time.Duration {
	d := time.Duration(1<<uint(attempt)) * 5 * time.Millisecond
	if d > 250*time.Millisecond {
		d = 250 * time.Millisecond
	}
	return d + time.Duration(rand.Int63n(int64(d)/2+1))
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
