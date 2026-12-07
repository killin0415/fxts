package risk

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/state"
)

// quoteMaxSkew is how far ahead of this process's own clock a quote may be
// stamped and still be believed. It stays here rather than in the shared cache
// because the cache takes the limit as a parameter — how far ahead is tolerable
// depends on what the price decides, and for a risk engine an unrecoverable future
// stamp is a price that can never be replaced, which is why one entry is dropped
// instead of the batch it arrived in.
const quoteMaxSkew = 5 * time.Second

// quotePass is one evaluation: apply what arrived, decide the accounts it could have
// moved, publish at most one burst, then answer every request that fed it.
//
// The order matters and is not a detail. Deciding before applying means deciding
// against prices that have already been superseded. Committing before publishing
// means a crash loses a decision Kafka believes was acted on.
func (e *Engine) quotePass(ctx context.Context, quoteReqs []*request) {
	start := e.now()

	var batches []wire.QuoteBatch
	for _, req := range quoteReqs {
		for _, m := range req.job.Msgs {
			b, err := wire.ParseQuoteBatch(m.Value)
			if err != nil {
				// A malformed batch is the producer's mistake. Dropping it is
				// the same thing trading does with one, and the next batch
				// carries the same symbols. The contract refuses a batch with no
				// usable quote in it, so a batch that parses here always carries
				// at least one price.
				metrics.DecodeFailures.Inc()
				logger.L.Warn("quote batch refused", "topic", req.job.Topic,
					"partition", req.job.Partition, "err", err)
				continue
			}
			batches = append(batches, b)
		}
	}

	var symbols []string
	var applied, discarded int
	if len(batches) > 0 {
		symbols, applied, discarded = e.applyQuotes(batches, start)
	}

	accounts := e.view.ForSymbols(symbols)
	err := e.evaluateAndPublish(ctx, accounts, applied, discarded, start)
	e.commit(quoteReqs, err)
}

// Price with the owner's clock after the authoritative rows arrive, not at the
// start of a potentially slow read.
func (e *Engine) evaluateAndPublish(ctx context.Context, accounts []*state.Account, applied, discarded int, start time.Time) error {
	verdicts := e.decide(accounts, start)
	planned := e.plan(verdicts, start)
	var publishErr error
	if len(planned) > 0 {
		if ctx.Err() != nil {
			publishErr = ctx.Err()
		} else if e.stopping.Load() {
			publishErr = errStopping
		} else {
			publishErr = e.publish(ctx, planned, start)
		}
	}

	// The clock that decided the pass also measures it, so a test clock reports a
	// duration a test can reason about rather than the gap between two epochs.
	e.report(verdicts, planned, publishErr, applied, discarded, start, e.now().Sub(start))
	return publishErr
}

// errStopping reports a pass that refused to publish because the process is
// shutting down. Leaving the offsets uncommitted is what makes the close happen
// after a restart rather than never.
var errStopping = errors.New("risk: shutting down, closes not published")

// applyQuotes merges batches last-wins per symbol and installs them. Merging
// before applying is what makes one burst decide once: applying three batches for
// EURUSD in turn would rebuild the cache map three times to reach one price.
func (e *Engine) applyQuotes(batches []wire.QuoteBatch, now time.Time) (symbols []string, applied, discarded int) {
	merged := make(map[string]wire.Quote)
	var newest int64
	future := 0
	for _, b := range batches {
		for _, q := range b.Quotes {
			// A price stamped ahead of this process is dropped per entry rather
			// than per batch: one producer with a broken clock must not be able to
			// discard the valid prices in the same message, and an unreplacable
			// quote would be a price that never moves.
			if time.Unix(0, q.Timestamp).Sub(now) > quoteMaxSkew {
				future++
				continue
			}
			if cur, ok := merged[q.Symbol]; ok && q.Timestamp <= cur.Timestamp {
				continue
			}
			merged[q.Symbol] = q
			if q.Timestamp > newest {
				newest = q.Timestamp
			}
		}
	}
	if future > 0 {
		logger.L.Warn("quote entries stamped ahead of this process, dropped",
			"entries", future, "skew_limit", quoteMaxSkew)
	}
	if len(merged) == 0 {
		return nil, 0, 0
	}

	batch := wire.QuoteBatch{
		Timestamp: newest,
		Quotes:    make([]wire.Quote, 0, len(merged)),
	}
	symbols = make([]string, 0, len(merged))
	for _, q := range merged {
		batch.Quotes = append(batch.Quotes, q)
		symbols = append(symbols, q.Symbol)
	}

	applied, discarded = e.cache.Apply(batch, quoteMaxSkew, now)
	if discarded > 0 {
		logger.L.Debug("quote entries discarded as not newer", "discarded", discarded)
	}
	sort.Strings(symbols)
	return symbols, applied, discarded
}

// decide evaluates each account. It logs nothing here: a per-account line every
// pass would be the only log line anyone reads, and it says nothing interesting
// about a book that is mostly fine. The summary in report carries the counts, and
// an Unpriced account is reported when it first becomes one.
func (e *Engine) decide(accounts []*state.Account, now time.Time) []Verdict {
	out := make([]Verdict, 0, len(accounts))
	for _, a := range accounts {
		if e.held[a.ID] {
			continue // this notification still needs its authoritative balance
		}
		out = append(out, Evaluate(a, e.cache, e.cfg.QuoteMaxAge, e.cfg.StopoutLevel, now))
	}
	return out
}

// No job is acknowledged after a read or publish failure. An acknowledgement
// failure belongs only to its job; return it so either transport can redeliver.
func (e *Engine) commit(reqs []*request, workErr error) {
	for _, req := range reqs {
		err := workErr
		if err == nil {
			err = req.job.Commit()
			if err != nil {
				logger.L.Warn("commit failed, records will be redelivered",
					"topic", req.job.Topic, "partition", req.job.Partition, "err", err)
			}
		}
		select {
		case req.done <- err:
		default:
		}
	}
}
