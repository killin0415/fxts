package risk

import (
	"context"
	"fmt"
	"slices"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/logger"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/metrics"
	"fxts_risk/internal/repo"
	"fxts_risk/internal/state"
)

type tradeReadResult struct {
	jobs []*request
	ids  []uuid.UUID
	snap repo.Snapshot
	err  error
}

// A success describes a committed transaction, not its position relative to
// the startup snapshot or other jobs. Read the named accounts once per group
// instead of applying an unversioned amount or opening a position from history.
// Only the owner examines jobs or changes claims. The reader only returns rows.
func (e *Engine) startTrades(ctx context.Context, jobs []*request) {
	affected := make(map[uuid.UUID]bool)
	for _, req := range jobs {
		for _, msg := range req.job.Msgs {
			ev, err := wire.ParseEvent(msg.Value)
			if err == nil {
				id, ok := ev.Account()
				if !ok {
					continue // a refusal may have no readable account
				}
				cmd := wire.CommandType(ev.CommandType)
				if ev.Status != wire.StatusOK {
					if cmd == wire.CloseOrder || cmd == wire.ForceClose {
						e.refusal(ev, id)
					}
					continue
				}
				err = validNotice(ev, id, cmd)
				if err == nil {
					affected[id] = true
					if cmd == wire.CloseOrder || cmd == wire.ForceClose {
						delete(e.byCommand, ev.CommandID)
					}
				}
			}
			if err != nil {
				metrics.DecodeFailures.Inc()
				logger.L.Warn("trade notification refused", "topic", req.job.Topic, "partition", req.job.Partition, "err", err)
			}
		}
	}
	if len(affected) == 0 {
		e.commit(jobs, nil)
		return
	}
	ids := make([]uuid.UUID, 0, len(affected))
	for id := range affected {
		ids = append(ids, id)
		e.held[id] = true
		e.protectAccount(id) // a full read already in flight cannot decide this account
	}
	slices.SortFunc(ids, uuid.UUID.Compare)
	e.readingTrades = true
	go func() {
		snap, err := e.db.SnapshotAccounts(ctx, ids) // repo bounds the read
		select {
		case e.tradeReads <- tradeReadResult{jobs, ids, snap, err}:
		case <-ctx.Done():
		}
	}()
}

// Still validate the wire data at this boundary; its amounts and timestamps
// are deliberately never used to decide what belongs in the current book.
func validNotice(ev wire.Event, id uuid.UUID, cmd wire.CommandType) error {
	switch cmd {
	case wire.PlaceOrder:
		d, err := ev.PlaceOrderData()
		if err != nil {
			return err
		}
		_, err = uuid.Parse(d.OrderID)
		return err
	case wire.CloseOrder, wire.ForceClose:
		d, err := ev.CloseData()
		if err != nil {
			return err
		}
		_, err = uuid.Parse(d.OrderID)
		return err
	case wire.CreateAccount, wire.UpdateBalance, wire.DeleteAccount:
		d, err := ev.AccountData()
		if err != nil {
			return err
		}
		rowID, err := uuid.Parse(d.AccountID)
		if err != nil || rowID != id {
			return fmt.Errorf("account notification payload does not match its envelope")
		}
		return nil
	default:
		return fmt.Errorf("unrecognized trade command: %q", cmd)
	}
}

func (e *Engine) finishTrades(ctx context.Context, res tradeReadResult) {
	e.readingTrades = false
	if e.readAgain && e.readTouched == nil {
		e.readAgain = false
		e.TriggerReconcile()
	}
	if res.err != nil {
		metrics.SyncFailures.Inc()
		logger.L.Warn("account refresh failed, decisions held and jobs uncommitted", "accounts", len(res.ids), "err", res.err)
		e.commit(res.jobs, res.err)
		return
	}
	if drift := e.view.ReplaceAccounts(res.snap, res.ids); len(drift) > 0 {
		metrics.StateDrift.Add(float64(len(drift)))
		e.logDrift(drift)
	}
	accounts := make([]*state.Account, 0, len(res.ids))
	for _, id := range res.ids {
		delete(e.held, id)
		if a := e.view.AccountOrNil(id); a != nil {
			accounts = append(accounts, a)
		} else {
			delete(e.logged, id)
		}
	}
	e.commit(res.jobs, e.evaluateAndPublish(ctx, accounts, 0, 0, e.now()))
}
