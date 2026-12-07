// Package risk runs the decision loop: apply what arrived, price what it
// touched, and ask trading to close whatever fell to the stop-out level.
//
// One goroutine owns the account view and this loop is it (docs/adr/fxts_risk/0001). Every
// input arrives through a channel — quote batches, event batches, reconcile
// results, a tick — so there is no lock around the view and no possibility of a
// decision made against a half-applied batch. A wrong FORCE_CLOSE cannot be
// un-said, so the model that removes the possibility is worth more than the
// throughput a lock would buy.
//
// Each pass ends with at most one Produce. A pass that cannot publish leaves its
// offsets uncommitted, so Kafka redelivers the same batch and the same decision is
// made again from the same state.
//
// See plan.go for the part that decides what to publish, and pass.go for one pass.
package risk

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/quote"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/repo"
	"fxts_risk/internal/state"
)

// Config is the tuned part of the environment, passed in rather than read here so
// a test can decide what a breach is and when a quote goes stale.
type Config struct {
	// StopoutLevel is the Margin Level at or below which positions are closed.
	StopoutLevel wire.Money
	// QuoteMaxAge is how old a held price may be and still decide.
	QuoteMaxAge time.Duration
	// SyncInterval is how often the view is reconciled and re-decided whole.
	SyncInterval time.Duration
	// CloseMaxAttempts bounds publishes for one close_id.
	CloseMaxAttempts int
	// ClosePendingTTL is how long a close_id stays claimed unanswered. After it
	// the claim is released, so a position that was never answered can be
	// decided again with a fresh close_id.
	ClosePendingTTL time.Duration
	// QuoteQueueMax is the inbound quote queue's capacity.
	QuoteQueueMax int
	// TradeQueueMax is the inbound event queue's capacity. That path blocks rather
	// than dropping, because a dropped event is a balance that never moved.
	TradeQueueMax int
	// TopicOrders is where FORCE_CLOSE is published.
	TopicOrders string
}

// Snapshotter is the database read the reconciler needs. repo.DB satisfies it; a
// test supplies something cheaper.
type Snapshotter interface {
	Snapshot(ctx context.Context) (repo.Snapshot, error)
	SnapshotAccounts(ctx context.Context, ids []uuid.UUID) (repo.Snapshot, error)
}

// Engine is the decision loop.
type Engine struct {
	cfg   Config
	view  *state.View
	cache *quote.Cache
	prod  broker.Producer
	db    Snapshotter

	// now is the clock. It is a field so a test can decide what "stale" and
	// "expired" mean without waiting for real time to pass.
	now func() time.Time

	quoteReqs  chan *request
	tradeReqs  chan *request
	snapshots  chan snapshotResult
	tradeReads chan tradeReadResult
	trigger    chan struct{}

	// Owner-only: accounts changed after a full reconcile was requested,
	// and accounts we must not price until a post-notification read succeeds.
	readTouched   map[uuid.UUID]bool
	readAgain     bool
	held          map[uuid.UUID]bool
	readingTrades bool

	// byCommand maps a command_id this process published to the order it asked to
	// close. Trading echoes command_id in every event it answers, which is how a
	// refusal finds the position it refused.
	byCommand map[uuid.UUID]uuid.UUID

	// logged is the last Level reported per breached account, so a breach that
	// persists across passes is not written again.
	logged map[uuid.UUID]wire.Money

	// lastSummary is when the last INFO pass line was written. A pass with
	// nothing to say stays quiet, so this is what proves the loop is still
	// running rather than stalled.
	lastSummary time.Time

	// The three counts from the last line that was written: how many accounts this
	// process could not decide, and how many it decided were below the level. A
	// quote batch changes none of them, which is what keeps a fast price feed from
	// writing one INFO line per batch; a breach that persists changes none of them
	// either, so the WARN and the summary about it are written once.
	lastBelow    int
	lastUnpriced int
	lastUnknown  int

	// lag reads consumer lag, installed by cmd once the consumers exist.
	lag func() map[string]int64

	// dropped counts quote batches discarded because the queue was full. It is
	// atomic because the producers that drop are the transport's goroutines.
	dropped  atomic.Int64
	stopping atomic.Bool
	stats    atomic.Pointer[Stats]
}

// request is one transport batch awaiting the loop's answer.
//
// done is buffered so the loop can report without blocking: a handler abandoned by
// a shutdown must not wedge the owner goroutine.
type request struct {
	job  broker.Job
	done chan error
}

// errDropped reports a batch the loop never took. Its offsets stay uncommitted on
// purpose: a later batch carries the same symbols, and committing a price nobody
// acted on is what the apply-then-commit ordering rules out.
var errDropped = errors.New("risk: quote batch discarded, queue full")

// Stats is the loop's last pass, published for /metrics and the tick summary. The
// loop writes it and the metrics ticker reads it; an atomic pointer is the whole
// of that agreement.
type Stats struct {
	Accounts        int
	Evaluated       int
	Unpriced        int
	Unknown         int
	Below           int
	ClosesPlanned   int
	ClosesPublished int
	QuoteApplied    int
	QuoteDiscarded  int
	QuotesDropped   int64
	Reason          string
}

func New(cfg Config, view *state.View, cache *quote.Cache, prod broker.Producer, db Snapshotter) *Engine {
	e := &Engine{
		cfg:        cfg,
		view:       view,
		cache:      cache,
		prod:       prod,
		db:         db,
		now:        time.Now,
		quoteReqs:  make(chan *request, cfg.QuoteQueueMax),
		tradeReqs:  make(chan *request, cfg.TradeQueueMax),
		snapshots:  make(chan snapshotResult, 1),
		tradeReads: make(chan tradeReadResult, 1),
		trigger:    make(chan struct{}, 1),
		held:       make(map[uuid.UUID]bool),
		byCommand:  make(map[uuid.UUID]uuid.UUID),
		logged:     make(map[uuid.UUID]wire.Money),
	}
	e.stats.Store(&Stats{Accounts: view.Count()})
	metrics.AccountsCached.Set(float64(view.Count()))
	metrics.ClosePending.Set(float64(view.PendingCount()))
	return e
}

// Now is the loop's clock, exposed so the metrics ticker reports the age the loop
// decided against rather than a second reading of the wall clock.
func (e *Engine) Now() time.Time { return e.now() }

// SetClock replaces the loop's clock. Tests use it to move a quote past
// QuoteMaxAge and a pending close past ClosePendingTTL.
func (e *Engine) SetClock(f func() time.Time) { e.now = f }

// View returns the owner-only view. Do not read it concurrently with Run.
func (e *Engine) View() *state.View { return e.view }

// Cache exposes the copy-on-write quote cache.
func (e *Engine) Cache() *quote.Cache { return e.cache }

// QuoteQueueDepth is how many quote batches are waiting for a pass.
func (e *Engine) QuoteQueueDepth() int { return len(e.quoteReqs) }

// Stats returns the last pass.
func (e *Engine) Stats() Stats { return *e.stats.Load() }

// TriggerReconcile asks for a reconcile now. A revoked fx.trades partition uses
// it: this service's state comes from the snapshot plus events rather than from
// partition ownership, so losing a partition must not lose the accounts that came
// through it.
func (e *Engine) TriggerReconcile() {
	select {
	case e.trigger <- struct{}{}:
	default:
	}
}

// StopQueued makes further passes refuse to publish. Shutdown stops emitting
// closes immediately, so a SIGTERM cannot leave a loop that keeps liquidating
// accounts while it drains.
func (e *Engine) StopQueued() { e.stopping.Store(true) }

// QuoteHandler is the broker.Handler for fx.quotes. It never blocks: the queue is
// drop-oldest, because a superseded price is worth nothing and a quote path that
// stalls would stall the decision loop.
func (e *Engine) QuoteHandler(ctx context.Context, job broker.Job) error {
	req := &request{job: job, done: make(chan error, 1)}
	select {
	case e.quoteReqs <- req:
	default:
		e.evictOldestQuote()
		select {
		case e.quoteReqs <- req:
		default:
			// Still full, so this batch goes instead of an older one. A batch
			// arriving now carries nothing the queued ones do not, and the
			// newest price wins anyway.
			e.dropped.Add(1)
			return errDropped
		}
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// evictOldestQuote drops the oldest buffered batch and tells its handler it was
// not acted on, which leaves that batch's offsets uncommitted.
func (e *Engine) evictOldestQuote() {
	select {
	case old := <-e.quoteReqs:
		e.dropped.Add(1)
		select {
		case old.done <- errDropped:
		default:
		}
	default:
	}
}

// TradeHandler is the broker.Handler for fx.trades. It blocks when the queue is
// full, which is deliberate: losing an event means losing a balance change, and
// consumer lag is the honest failure mode for a loop that cannot keep up.
func (e *Engine) TradeHandler(ctx context.Context, job broker.Job) error {
	req := &request{job: job, done: make(chan error, 1)}
	select {
	case e.tradeReqs <- req:
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// snapshotResult is a reconcile's outcome, carried back to the owner goroutine.
type snapshotResult struct {
	snap repo.Snapshot
	err  error
}

// Run owns the view and decides until ctx is cancelled. It returns when the loop
// stops, having published nothing further.
func (e *Engine) Run(ctx context.Context) error {
	ticker := time.NewTicker(e.cfg.SyncInterval)
	defer ticker.Stop()

	for {
		trades := e.tradeReqs
		if e.readingTrades {
			trades = nil // bounded broker queue; other inputs keep running
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			e.TriggerReconcile()
		case <-e.trigger:
			e.requestSnapshot(ctx)
		case req := <-e.quoteReqs:
			e.quotePass(ctx, e.collectQuotes(req))
		case req := <-trades:
			jobs := []*request{req}
			// Only take what was already buffered: a hot stream cannot starve
			// the read or grow an unbounded coalesced group.
			for n := len(trades); n > 0; n-- {
				jobs = append(jobs, <-trades)
			}
			e.startTrades(ctx, jobs)
		case res := <-e.tradeReads:
			e.finishTrades(ctx, res)
		case res := <-e.snapshots:
			e.applySnapshot(ctx, res)
		}
	}
}

// collectQuotes drains everything queued behind the batch already taken, so one
// pass covers every price that arrived while it was waiting. Coalescing is
// last-wins per symbol, so a burst of three batches for one symbol decides once.
func (e *Engine) collectQuotes(first *request) []*request {
	out := []*request{first}
	for {
		select {
		case req := <-e.quoteReqs:
			out = append(out, req)
		default:
			return out
		}
	}
}

// requestSnapshot starts a reconcile on its own goroutine. It must not run in the
// loop: a read that blocks is a loop that stops deciding, and the database being
// slow is not a reason to stop watching prices.
//
// A reconcile already in flight is not stacked: subsequent requests coalesce into one follow-up.
func (e *Engine) requestSnapshot(parent context.Context) {
	if e.readTouched != nil || e.readingTrades {
		e.readAgain = true
		return
	}
	e.readTouched = make(map[uuid.UUID]bool)
	go func() {
		ctx, cancel := context.WithTimeout(parent, repo.ReadTimeout+5*time.Second)
		defer cancel()
		snap, err := e.db.Snapshot(ctx)
		select {
		case e.snapshots <- snapshotResult{snap: snap, err: err}:
		case <-parent.Done():
		}
	}()
}
