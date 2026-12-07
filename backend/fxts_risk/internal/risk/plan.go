package risk

import (
	"context"
	"fmt"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/state"
)

// maxLoggedOrders bounds the order_ids written in one breach line. A book with a
// hundred breached accounts is a hundred decisions worth reporting, but a log line
// that runs to five kilobytes reports nothing.
const maxLoggedOrders = 20

// Planned is one FORCE_CLOSE this pass wants to send.
type Planned struct {
	Account uuid.UUID
	Order   uuid.UUID
	CloseID uuid.UUID
	// CommandID is fresh for every attempt. Trading ages commands against
	// CMD_MAX_AGE, so reusing an id across attempts would get the retry refused
	// STALE_COMMAND before it was ever considered.
	CommandID uuid.UUID
	Message   broker.Message
}

// plan turns breaches into close requests.
//
// A breached account has every open position claimed: one position closing changes
// the account's Equity and Used Margin, and the other positions are still under
// water by the arithmetic that made the account breach. Trading re-decides each
// order on its own terms inside its close transaction, so claiming all of them is
// a burst rather than a guess about the order they should close in.
//
// An order already claimed is not asked for twice within ClosePendingTTL — that
// window is trading's answer arriving. Once the window passes, the same close_id is
// tried again; after CLOSE_MAX_ATTEMPTS the claim goes cold for one more window and
// is then released, so a fresh close_id asks for the position again.
func (e *Engine) plan(verdicts []Verdict, now time.Time) []Planned {
	var out []Planned

	for _, v := range verdicts {
		if !v.Breach {
			// The account has come back above the level: forget it so a later
			// breach is reported as a new one.
			delete(e.logged, v.Account.ID)
			continue
		}

		var orders []uuid.UUID
		for _, p := range sortedPositions(v.Account) {
			pend, ok := e.claim(v.Account.ID, p.OrderID, now)
			if !ok {
				continue
			}
			id, msg, err := closeCommand(e.cfg.TopicOrders, v.Account.ID, p.OrderID, pend.CloseID)
			if err != nil {
				// Four UUIDs and a known source cannot fail to encode. If it ever
				// did, releasing the claim is the honest answer: nothing was asked
				// for, so the position is left to be decided again rather than held
				// claimed against a command that was never sent.
				e.view.Release(p.OrderID)
				logger.L.Error("force close could not be encoded, position left for the next pass",
					"account_id", v.Account.ID, "order_id", p.OrderID, "err", err)
				continue
			}
			out = append(out, Planned{
				Account: v.Account.ID, Order: p.OrderID, CloseID: pend.CloseID,
				CommandID: id, Message: msg,
			})
			orders = append(orders, p.OrderID)
		}

		e.reportBreach(v, orders, now)
	}
	return out
}

// closeCommand builds one FORCE_CLOSE message on the contract's own envelope: the
// payload that names the position it ends, with no owner claimed (fxts_common's
// wire.UserUnknown — this service never reads the gateway's binding), stamped now
// rather than when the breach was first seen so a retry is aged by trading against
// the attempt and not against the pass that noticed it.
//
// The command_id it returns is the one in the envelope: trading answers on
// command_id, which is how a later refusal finds the position this asked to close.
// The source header is not authorization — trading honors the envelope's source —
// it is there so a consumer of fx.orders can filter this service's commands without
// decoding a payload.
func closeCommand(topic string, accountID, orderID, closeID uuid.UUID) (uuid.UUID, broker.Message, error) {
	cmd, err := wire.NewCommand(wire.ForceClose, wire.SourceRiskEngine, wire.CloseOrderPayload{
		UserID:    wire.UserUnknown,
		AccountID: accountID,
		CloseID:   closeID,
		OrderID:   orderID,
	})
	if err != nil {
		return uuid.UUID{}, broker.Message{}, err
	}
	value, err := cmd.Marshal()
	if err != nil {
		return uuid.UUID{}, broker.Message{}, err
	}
	return cmd.CommandID, broker.Message{
		Topic:   topic,
		Key:     accountKey(accountID),
		Value:   value,
		Headers: map[string]string{"source": wire.SourceRiskEngine},
	}, nil
}

// claim returns the close request to use for an order, or false when this pass must
// leave it alone.
func (e *Engine) claim(accountID, orderID uuid.UUID, now time.Time) (*state.Pending, bool) {
	p, ok := e.view.PendingFor(orderID)
	if !ok {
		return e.view.Claim(accountID, orderID, now), true
	}

	if now.Before(p.Next) {
		// Cooling down: either trading has not answered yet, or this code is one
		// retrying immediately cannot fix.
		return nil, false
	}

	if p.Exhausted {
		// The old close_id had its attempts and got nothing useful back. Release
		// it, so this pass asks again with a fresh close_id and a fresh timestamp.
		e.view.Release(orderID)
		return e.view.Claim(accountID, orderID, now), true
	}

	if p.Attempts >= e.cfg.CloseMaxAttempts {
		p.Exhausted = true
		p.Next = now.Add(e.cfg.ClosePendingTTL)
		metrics.CloseAttemptsExhausted.Inc()
		logger.L.Warn("close attempts exhausted, holding before a fresh close_id",
			"account_id", accountID, "order_id", orderID, "close_id", p.CloseID,
			"attempts", p.Attempts, "last_refusal", string(p.Refused),
			"retry_after", e.cfg.ClosePendingTTL)
		return nil, false
	}
	return p, true
}

// reportBreach writes one WARN the first time an account breaches, and nothing
// while it stays there. An account below the level is a state, and repeating the
// same line every pass turns the one number an operator wants into noise; the
// ongoing count lives on fxts_risk_accounts_below_threshold instead.
func (e *Engine) reportBreach(v Verdict, orders []uuid.UUID, now time.Time) {
	if _, seen := e.logged[v.Account.ID]; seen {
		return
	}
	e.logged[v.Account.ID] = v.Level

	ids := make([]string, 0, len(orders))
	for i, id := range orders {
		if i == maxLoggedOrders {
			ids = append(ids, fmt.Sprintf("…and %d more", len(orders)-maxLoggedOrders))
			break
		}
		ids = append(ids, id.String())
	}
	logger.L.Warn("account below stop-out level",
		"account_id", v.Account.ID,
		"margin_level", v.Level.StringFixed(4),
		"equity", v.Equity.StringFixed(10),
		"used_margin", v.Used.StringFixed(10),
		"stopout_level", e.cfg.StopoutLevel.StringFixed(2),
		"positions", len(orders),
		"orders", ids,
		"status", v.Account.Status)
	_ = now
}

// publish sends the whole burst in one Produce.
//
// One call is what makes a tick's decision atomic from the broker's point of view:
// either the whole burst is acknowledged and the offsets move, or nothing moves and
// Kafka redelivers the batch that produced it. A half-sent burst would mean an
// account partially closed for reasons nobody recorded.
func (e *Engine) publish(ctx context.Context, planned []Planned, now time.Time) error {
	msgs := make([]broker.Message, 0, len(planned))
	for _, pl := range planned {
		msgs = append(msgs, pl.Message)
	}

	if err := e.prod.Produce(ctx, msgs); err != nil {
		// The claims keep their attempt counts untouched: nothing was sent, so
		// nothing was tried. The offsets stay uncommitted and the same decision
		// is made again from the same state.
		metrics.SyncFailures.Inc()
		logger.L.Error("close burst not published, records left uncommitted",
			"closes", len(planned), "err", err)
		return err
	}

	for _, pl := range planned {
		p, ok := e.view.PendingFor(pl.Order)
		if !ok {
			// The order left the view while the burst was in flight, which means
			// its close has already been answered. Nothing to record.
			continue
		}
		p.Attempts++
		p.Next = now.Add(e.cfg.ClosePendingTTL)
		e.byCommand[pl.CommandID] = pl.Order
	}
	metrics.ClosePublished.Add(float64(len(planned)))
	logger.L.Info("close burst published", "closes", len(planned), "topic", e.cfg.TopicOrders)
	return nil
}

// refusal classifies a refusal of a close this process asked for.
//
// A retriable code leaves the claim in place and clears its cooldown, so the next
// pass retries the same close_id promptly. A permanent one means trading knows
// something about that order this process does not — it is closed, or its account
// is gone — so the position leaves the view instead of being asked for forever.
func (e *Engine) refusal(evn wire.Event, accountID uuid.UUID) {
	orderID, ok := e.byCommand[evn.CommandID]
	if !ok {
		// Not our command. Trading answers everybody's closes on the same topic.
		return
	}
	delete(e.byCommand, evn.CommandID)

	code := evn.Code()
	metrics.ObserveRefusal(code)
	if code.ClockFault() {
		// The counter says the number; this line says which order and which two
		// clocks to compare, which is what makes it actionable.
		logger.L.Error("close refused over clock disagreement — a clock is wrong",
			"code", string(code), "account_id", accountID, "order_id", orderID,
			"err", evn.Error,
			"advice", "compare this process's clock with trading's against one source")
	}

	p, ok := e.view.PendingFor(orderID)
	if !ok {
		return
	}

	switch {
	case code.Retriable():
		p.Refused = code
		// Retrying is allowed immediately: the attempt is consumed, and the next
		// pass is only a tick away.
		p.Next = e.now()
		logger.L.Warn("close refused, will retry",
			"code", string(code), "account_id", accountID, "order_id", orderID,
			"close_id", p.CloseID, "attempts", p.Attempts, "err", evn.Error)

	case code == wire.CodeOrderNotOpen || code == wire.CodeOrderConflict ||
		code == wire.CodeAccountNotFound || code == wire.CodeAccountDeleted:
		// Trading is right about this order and we are not. Keeping it would mean
		// deciding a stop-out against a position that is already gone.
		e.protectAccount(accountID)
		e.view.DropPosition(accountID, orderID)
		logger.L.Warn("close refused permanently, position dropped from the view",
			"code", string(code), "account_id", accountID, "order_id", orderID,
			"err", evn.Error)

	default:
		// VALIDATION or UNKNOWN_COMMAND against our own envelope means the two
		// services disagree about something structural. Retrying the same
		// close_id would only be answered with the same refusal, and dropping the
		// position would leave it unwatched: hold the claim for one window, then
		// let the next decision use a fresh close_id.
		p.Next = e.now().Add(e.cfg.ClosePendingTTL)
		p.Exhausted = true
		p.Refused = code
		logger.L.Error("close refused with a code that should not answer a risk-engine close",
			"code", string(code), "account_id", accountID, "order_id", orderID,
			"close_id", p.CloseID, "err", evn.Error)
	}
}

// report writes the pass's summary and publishes the numbers /metrics reads.
//
// The summary is one INFO line, and it is written when the pass decided something or
// could not: a close planned, a publish that failed, a count of Undecidable or
// below-the-level accounts that moved, the first line this process has ever written, or
// a heartbeat that is due. A pass that decided nothing because every price went stale
// has to look different from a pass with nothing to do — otherwise a risk engine that
// has stopped watching is indistinguishable from a market that is calm.
//
// Metrics are updated on every pass regardless, because a gauge nobody sets is
// indistinguishable from zero, and they are where the quote stream is counted.
func (e *Engine) report(verdicts []Verdict, planned []Planned, publishErr error, applied, discarded int, start time.Time, took time.Duration) {
	var unpriced, unknown, below int
	for _, v := range verdicts {
		switch v.Cause {
		case CauseUnpriced:
			unpriced++
		case CauseUnknown:
			unknown++
		default:
			if v.Breach {
				below++
			}
		}
	}
	evaluated := len(verdicts) - unpriced - unknown

	published := 0
	if publishErr == nil {
		published = len(planned)
	}

	reason := ""
	switch {
	case publishErr != nil:
		reason = publishErr.Error()
	case len(verdicts) == 0:
		reason = "nothing moved"
	}

	metrics.AccountsCached.Set(float64(e.view.Count()))
	metrics.AccountsEvaluated.Set(float64(evaluated))
	metrics.AccountsUnpriced.Set(float64(unpriced))
	metrics.AccountsBelowThreshold.Set(float64(below))
	metrics.ClosePending.Set(float64(e.view.PendingCount()))
	metrics.EvaluateDuration.Observe(took.Seconds())

	e.stats.Store(&Stats{
		Accounts:        e.view.Count(),
		Evaluated:       evaluated,
		Unpriced:        unpriced,
		Unknown:         unknown,
		Below:           below,
		ClosesPlanned:   len(planned),
		ClosesPublished: published,
		QuoteApplied:    applied,
		QuoteDiscarded:  discarded,
		QuotesDropped:   e.dropped.Load(),
		Reason:          reason,
	})

	if !e.summaryWorthWriting(len(planned), below, unpriced, unknown, publishErr) {
		return
	}
	e.lastSummary = start
	e.lastBelow = below
	e.lastUnpriced = unpriced
	e.lastUnknown = unknown

	fields := []any{
		"accounts", e.view.Count(),
		"quotes_held", e.cache.Held(),
		"quote_applied", applied,
		"evaluated", evaluated,
		"unpriced", unpriced,
		"unknown", unknown,
		"breaches", below,
		"closes_planned", len(planned),
		"closes_published", published,
		"close_pending", e.view.PendingCount(),
		"quote_queue", len(e.quoteReqs),
		"quote_dropped", e.dropped.Load(),
		"took_ms", took.Milliseconds(),
	}
	if reason != "" {
		fields = append(fields, "reason", reason)
	}
	if lag := e.Lag(); len(lag) > 0 {
		fields = append(fields, "lag", lag)
	}
	logger.L.Info("risk.evaluate", fields...)
}

// summaryWorthWriting decides whether this pass gets an INFO line: a pass that
// decided something, changed which accounts it can decide, or is due as a heartbeat.
//
// Applying quotes is deliberately not a reason. A price feed delivers one batch per
// tick, so "it applied a quote" would write a line at the market's rate — thousands a
// day, each saying nothing was decided. Those quotes are already counters on
// /metrics, and the heartbeat says the loop is alive without them.
func (e *Engine) summaryWorthWriting(planned, below, unpriced, unknown int, publishErr error) bool {
	if planned > 0 || publishErr != nil {
		return true
	}
	// What this process could not decide, and how many it decided to be below the
	// level: a symbol going stale, a balance arriving, an account crossing the
	// line. These counts move on transitions rather than on every tick.
	//
	// `evaluated` is deliberately not compared. A quote pass evaluates only the
	// accounts its symbols could have moved while a reconcile evaluates the whole
	// book, so that number alternates between two values with nothing having been
	// decided differently — comparing it would write two summaries every
	// SYNC_INTERVAL for a book that had not moved.
	if below != e.lastBelow || unpriced != e.lastUnpriced || unknown != e.lastUnknown {
		return true
	}
	// Nothing has been written yet, so the first pass always writes one: that line
	// is this process saying what it can decide at all, which is the difference
	// between a feed that arrived and one that did not.
	if e.lastSummary.IsZero() {
		return true
	}
	return e.now().Sub(e.lastSummary) >= e.cfg.SyncInterval
}

// SetLag installs the function that reads consumer lag, so the tick summary can
// name a topic this process has stopped keeping up with. cmd/riskd installs it
// once its consumers exist.
func (e *Engine) SetLag(f func() map[string]int64) { e.lag = f }

// Lag reports consumer lag, or an empty map when no reader was installed.
func (e *Engine) Lag() map[string]int64 {
	if e.lag == nil {
		return nil
	}
	return e.lag()
}

// accountKey is the partition key of a published command: the account_id, which is
// what keeps one account's commands in the order they were produced.
func accountKey(id uuid.UUID) string { return id.String() }
