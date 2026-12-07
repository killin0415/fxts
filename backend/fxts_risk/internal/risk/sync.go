package risk

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/logger"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/state"
)

// maxLoggedDrift bounds the drift lines written by one reconcile. A book that
// drifts everywhere is one cause, not ten thousand findings.
const maxLoggedDrift = 20

// An event received during the read may be newer than the database snapshot.
func (e *Engine) protectAccount(id uuid.UUID) {
	if e.readTouched != nil {
		e.readTouched[id] = true
	}
}

// applySnapshot refreshes accounts untouched since the read began and then
// evaluates the whole book. An empty result removes all unprotected accounts;
// a failed read changes nothing.
func (e *Engine) applySnapshot(ctx context.Context, res snapshotResult) {
	keep := e.readTouched
	e.readTouched = nil
	if e.readAgain {
		e.readAgain = false
		e.TriggerReconcile()
	}
	if res.err != nil {
		metrics.SyncFailures.Inc()
		logger.L.Warn("reconcile failed, keeping the view from the last one",
			"err", res.err, "accounts_held", e.view.Count())
		return
	}

	start := e.now()
	drift := e.view.ReplaceExcept(res.snap, keep)
	// A full read requested after a previous scoped failure also establishes
	// the affected account's current state. Never lift a later invalidation.
	for id := range e.held {
		if !keep[id] {
			delete(e.held, id)
		}
	}
	if len(drift) > 0 {
		metrics.StateDrift.Add(float64(len(drift)))
		e.logDrift(drift)
	}
	logger.L.Info("reconcile",
		"accounts", e.view.Count(),
		"snapshot_positions", len(res.snap.Orders), "accounts_protected", len(keep),
		"drift", len(drift))

	// There is no broker job to acknowledge on a periodic reconcile. Failed
	// publishes retain their claims and are eligible for the next decision.
	e.evaluateAndPublish(ctx, e.view.Accounts(), 0, 0, start)
}

// logDrift reports accounts whose quota does not match balance minus used margin.
//
// It is reported and never repaired: this service has no write path, and the
// invariant is trading's to maintain. Quota never decides a stop-out — Margin
// Level is Equity over Used Margin — so drift cannot cause a wrong close. It is a
// signal that something elsewhere in the family is not holding its own invariant.
func (e *Engine) logDrift(drift []state.Drift) {
	lines := make([]string, 0, maxLoggedDrift)
	for i, d := range drift {
		if i == maxLoggedDrift {
			lines = append(lines, fmt.Sprintf("…and %d more", len(drift)-maxLoggedDrift))
			break
		}
		lines = append(lines, fmt.Sprintf("%s expected %s actual %s",
			d.Account, d.Expected.StringFixed(10), d.Actual.StringFixed(10)))
	}
	logger.L.Warn("quota does not match balance minus used margin",
		"accounts", len(drift), "drift", lines)
}

// ObserveMetrics sets the gauges no pass writes: cache size and age, queue depth,
// and how far behind
// each consumer is. A pass reports what a pass knows; this is what keeps the other
// numbers moving when no pass is happening, so a quiet feed still shows up.
func (e *Engine) ObserveMetrics(now time.Time) {
	metrics.QuoteSymbols.Set(float64(e.cache.Held()))
	metrics.QuoteAgeSeconds.Set(e.cache.OldestAge(now).Seconds())
	metrics.QueueDepth.Set(float64(len(e.quoteReqs)))
	for topic, lag := range e.Lag() {
		metrics.ConsumerLag.WithLabelValues(topic).Set(float64(lag))
	}
}
