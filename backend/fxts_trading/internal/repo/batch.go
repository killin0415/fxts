package repo

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/model"
)

// ApplyPlace resolves a batch of PLACE_ORDER in one transaction: it reads the rows
// it is about to write, commits the orders that can succeed, and answers each order
// it cannot write with the guard that refused it.
//
// Accounts are locked in sorted order before any order row is read or written, and
// the order rows are locked in sorted order after them — the same order the
// one-at-a-time path takes them in, which is what keeps two concurrent transactions
// from deadlocking on the same rows (docs/adr/fxts_trading/0002).
func (d *DB) ApplyPlace(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
	var outcomes []model.Outcome
	var st stamp
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, st, err = d.placeTx(tctx, tx, items)
		return err
	})
	if err != nil {
		return nil, err
	}
	d.stampCommitted(ctx, st)
	return outcomes, nil
}

// placeTx decides every item's answer before it writes anything, then writes the
// accepted subset. Refusing an order is that order's outcome, not the batch's: a
// batch is a transport artifact, so what else happened to be loaded into the same
// flush must not change an answer beyond the one rule below — one account is judged
// against the whole demand this flush makes of it.
//
// It also reports the stamp the transaction earned: the orders it wrote, whose
// commit_at is recorded once the commit returns.
func (d *DB) placeTx(ctx context.Context, tx pgx.Tx, items []model.Item) ([]model.Outcome, stamp, error) {
	now := time.Now().UnixNano()

	accIDs := accountIDs(items)
	accounts, err := lockAccounts(ctx, tx, accIDs)
	if err != nil {
		return nil, noStamp, err
	}

	ordIDs := orderIDs(items)

	// The rows this batch would write, read under the same row locks it would write
	// them under. Reading first is what turns "a guard refused something" from a
	// rolled-back transaction into a per-item answer.
	existing, err := lockOrders(ctx, tx, ordIDs)
	if err != nil {
		return nil, noStamp, err
	}

	verdicts := make([]placeVerdict, len(items))
	winner := make(map[uuid.UUID]int, len(items))
	for i, it := range items {
		if r, seen := existing[it.OrderID]; seen {
			if r.AccountID != it.Account || r.Symbol != it.Symbol ||
				r.Side != it.Side || r.Amount != it.Amount {
				verdicts[i] = refusePlace(it, wire.Rejectf(wire.CodeOrderConflict,
					"order %s already exists with different fields", it.OrderID))
				continue
			}
			// A redelivered PLACE_ORDER: the row exists, so the first attempt
			// committed. Answer from that row and take no margin a second time.
			verdicts[i] = placeVerdict{
				state: vEcho, item: it,
				data: placeData(it.OrderID, r.Symbol, r.Side, r.Amount, r.Quote, r.Margin),
			}
			continue
		}

		// A duplicate of a previously priced candidate reports what that writer
		// earns. An earlier unpriceable attempt never claims the order ID.
		if j, exists := winner[it.OrderID]; exists {
			w := verdicts[j].item
			if w.Account != it.Account || w.Symbol != it.Symbol || w.Side != it.Side || w.Amount != it.Amount {
				verdicts[i] = refusePlace(it, wire.Rejectf(wire.CodeOrderConflict, "order %s already exists with different fields", it.OrderID))
			} else {
				verdicts[i] = placeVerdict{state: vFollow, item: it, writer: j}
			}
			continue
		}
		normalizeReservation(&it)
		if it.PriceReject != nil {
			verdicts[i] = refusePlace(it, *it.PriceReject)
			continue
		}
		a, ok := accounts[it.Account]
		if !ok {
			verdicts[i] = refusePlace(it, wire.Rejectf(wire.CodeAccountNotFound,
				"account %s does not exist", it.Account))
			continue
		}
		if a.status != "ACTIVE" {
			verdicts[i] = refusePlace(it, wire.Rejectf(wire.CodeAccountDeleted,
				"account %s is deleted", it.Account))
			continue
		}
		verdicts[i] = placeVerdict{state: vWaiting, item: it}
		winner[it.OrderID] = i
	}

	// What each account is asked for, counted over the orders this batch will
	// actually write for it.
	need := make(map[uuid.UUID]wire.Money, len(accIDs))
	for _, id := range ordIDs {
		i, ok := winner[id]
		if !ok {
			continue
		}
		it := verdicts[i].item
		need[it.Account] = need[it.Account].Add(it.Margin)
	}

	// One quota decision per account, against everything this flush demands from it.
	// Deciding order by order would make an order's answer depend on the accident of
	// batch composition: two orders that fit together must both be accepted, and two
	// that do not fit together must both be refused.
	short := make(map[uuid.UUID]bool, len(need))
	for id, total := range need {
		if accounts[id].quota.LessThan(total) {
			short[id] = true
		}
	}

	for _, id := range ordIDs {
		i, ok := winner[id]
		if !ok {
			continue
		}
		v := &verdicts[i]
		it := v.item
		if short[it.Account] {
			v.state = vRefuse
			v.reject = wire.Rejectf(wire.CodeInsufficientQuota,
				"quota %s below the %s account %s needs for this batch",
				accounts[it.Account].quota, need[it.Account], it.Account)
			continue
		}
		v.state = vWrite
	}

	// Followers report what the copy that wrote their order id reported — the same
	// success, or the same refusal. Two copies of one command cannot answer twice
	// with different news.
	for i := range items {
		v := &verdicts[i]
		if v.state != vFollow {
			continue
		}
		if verdicts[v.writer].state == vRefuse {
			v.state = vRefuse
			v.reject = verdicts[v.writer].reject
			continue
		}
		v.state = vEcho
		w := verdicts[v.writer].item
		v.data = placeData(w.OrderID, w.Symbol, w.Side, w.Amount, w.Price, w.Margin)
	}

	// Deduct first, with the guard inside the statement. PostgreSQL re-checks it
	// after the lock it already holds, so the row is still the authority even though
	// the comparison above ran: a disagreement here is an assertion about this
	// transaction, not a business answer, and the batch rolls back for the drain.
	var batch pgx.Batch
	deduct := make([]uuid.UUID, 0, len(need))
	for _, id := range accIDs {
		if short[id] || !need[id].IsPositive() {
			continue
		}
		batch.Queue(`
			UPDATE accounts SET quota = quota - $1, updated_at = $2
			 WHERE account_id = $3 AND quota >= $1`,
			toNumeric(need[id]), now, pguuid.To(id))
		deduct = append(deduct, id)
	}
	if len(deduct) > 0 {
		// The reader must be closed before the COPY below, which needs the same
		// connection: an open batch reader leaves the connection busy, and PostgreSQL
		// fails the next statement rather than queuing it.
		br := tx.SendBatch(ctx, &batch)
		err := readDeductions(br, deduct, need)
		if closeErr := br.Close(); err == nil {
			err = closeErr
		}
		if err != nil {
			return nil, noStamp, err
		}
	}

	writes := make([]model.Item, 0, len(winner))
	for _, id := range ordIDs {
		i, ok := winner[id]
		if ok && verdicts[i].state == vWrite {
			writes = append(writes, verdicts[i].item)
		}
	}
	if len(writes) > 0 {
		values := make([][]any, 0, len(writes))
		for _, it := range writes {
			values = append(values, []any{
				pguuid.To(it.OrderID), pguuid.To(it.Account), it.Symbol, it.Side, it.Amount,
				toNumeric(it.Price), toNumeric(it.Margin),
				"OPEN", int64(it.Command.Timestamp), now, recvNano(it.RecvAt),
			})
		}
		cols := []string{
			"order_id", "account_id", "symbol", "side", "amount",
			"order_quote", "margin", "status", "created_at", "updated_at", "recv_at",
		}
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"orders"}, cols, pgx.CopyFromRows(values))
		if err != nil {
			// A duplicate order_id that the read above did not see is a race with
			// another worker, not a business answer. The drain re-runs every item
			// and names each one, so a replay answers from the committed row.
			return nil, noStamp, err
		}
		if n != int64(len(writes)) {
			return nil, noStamp, fmt.Errorf("%w: copied %d of %d orders", model.ErrRollback, n, len(writes))
		}
	}

	// The orders this transaction wrote, and so the rows whose commit_at is recorded
	// once the commit returns. Refused and echoed items created no row: an echoed
	// order already carries the stamp the first attempt left on it.
	stamped := make([]uuid.UUID, 0, len(writes))
	for _, it := range writes {
		stamped = append(stamped, it.OrderID)
	}

	outcomes := make([]model.Outcome, 0, len(items))
	for i := range items {
		v := verdicts[i]
		it := v.item
		switch v.state {
		case vWrite:
			outcomes = append(outcomes, model.OK(v.item, placeData(it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)))
		case vEcho:
			outcomes = append(outcomes, model.OK(v.item, v.data))
		default:
			outcomes = append(outcomes, model.Rejected(v.item, v.reject))
		}
	}
	return outcomes, stampRows(commitAtOrders, stamped), nil
}

// readDeductions reads one result per guarded deduction. A statement that affected no
// row is the guard refusing what the locked read had already promised: that
// disagreement is an assertion about this transaction, not a business answer, so it
// rolls the batch back and the drain names each item on its own.
func readDeductions(br pgx.BatchResults, deduct []uuid.UUID, need map[uuid.UUID]wire.Money) error {
	for _, id := range deduct {
		tag, err := br.Exec()
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return fmt.Errorf("%w: quota guard refused %s on account %s after the lock",
				model.ErrRollback, need[id], id)
		}
	}
	return nil
}

// ApplyClose closes orders and credits the accounts that owned them, in one
// transaction, answering per item exactly as ApplyPlace does.
//
// The order rows are read because they, not the payload, decide the arithmetic:
// side, amount and the price the order opened at. Quotes are fetched after that
// read so a close cannot be priced from a snapshot the engine held when the
// message arrived.
func (d *DB) ApplyClose(ctx context.Context, items []model.Item, at model.QuoteAt) ([]model.Outcome, error) {
	var outcomes []model.Outcome
	var st stamp
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, st, err = d.closeTx(tctx, tx, items, at)
		return err
	})
	if err != nil {
		return nil, err
	}
	d.stampCommitted(ctx, st)
	return outcomes, nil
}

func (d *DB) closeTx(ctx context.Context, tx pgx.Tx, items []model.Item, at model.QuoteAt) ([]model.Outcome, stamp, error) {
	now := time.Now()

	// Account locks first, in sorted order, then order rows in sorted order, then
	// the close history. This is the same order closeOne takes the rows in, and the
	// reason a close in this batch cannot deadlock against a one-at-a-time close in
	// another worker.
	accIDs := accountIDs(items)
	accounts, err := lockAccounts(ctx, tx, accIDs)
	if err != nil {
		return nil, noStamp, err
	}
	ordIDs := orderIDs(items)
	orders, err := lockOrders(ctx, tx, ordIDs)
	if err != nil {
		return nil, noStamp, err
	}
	closed, err := closeHistories(ctx, tx, ordIDs)
	if err != nil {
		return nil, noStamp, err
	}

	verdicts := make([]closeVerdict, len(items))
	winner := make(map[uuid.UUID]int, len(items))
	for i, it := range items {
		if _, ok := accounts[it.Account]; !ok {
			verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeAccountNotFound,
				"account %s does not exist", it.Account))
			continue
		}
		r, ok := orders[it.OrderID]
		if !ok {
			verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeOrderNotOpen,
				"order %s does not exist", it.OrderID))
			continue
		}
		if r.AccountID != it.Account {
			verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeOrderConflict,
				"order %s belongs to account %s, not %s", it.OrderID, r.AccountID, it.Account))
			continue
		}
		// The row, not the payload, decides the arithmetic from here on.
		it.Symbol, it.Side, it.Amount, it.Margin = r.Symbol, r.Side, r.Amount, r.Margin

		if c, seen := closed[it.OrderID]; seen {
			if c.CloseID == it.CloseID {
				// The same close arriving twice. The stored row is the truth about
				// what was credited, so it is what we report: a replay must not
				// claim different numbers than the first attempt. It reads no
				// account row, so it reports no post-state either.
				verdicts[i] = closeVerdict{state: vEcho, item: it,
					data: closeData(c.CloseID, it.OrderID, c.Symbol, c.Quote, c.Change, it.Margin, nil)}
				continue
			}
			verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeOrderNotOpen,
				"order %s was closed by %s, not %s", it.OrderID, c.CloseID, it.CloseID))
			continue
		}
		if r.Status != "OPEN" {
			verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeOrderNotOpen,
				"order %s is closed and has no close row", it.OrderID))
			continue
		}

		// Only the winning close needs a price. A follower receives the
		// winner's execution even if the cache changes between items.
		if j, exists := winner[it.OrderID]; exists {
			if items[j].CloseID == it.CloseID {
				verdicts[i] = closeVerdict{state: vFollow, item: it, writer: j}
			} else {
				verdicts[i] = refuseClose(it, wire.Rejectf(wire.CodeOrderNotOpen, "order %s was closed by %s, not %s", it.OrderID, items[j].CloseID, it.CloseID))
			}
			continue
		}
		quote, err := at(r.Symbol, now)
		if err != nil {
			// NO_QUOTE and QUOTE_STALE are answers, not accidents: an order on a
			// symbol nobody is quoting does not become closable by trying again.
			verdicts[i] = refuseClose(it, rejectFromErr(err))
			continue
		}
		price, refusal := closePrice(r.Side, quote)
		if refusal != nil {
			verdicts[i] = refuseClose(it, *refusal)
			continue
		}
		it.CloseQuote = price
		it.BalanceChange = realizedPnl(r, it.CloseQuote)
		verdicts[i] = closeVerdict{state: vWrite, item: it}
		winner[it.OrderID] = i
	}

	// A follower reports the numbers the winner credited. Nothing here re-reads the
	// account row, so it reports no post-state — as a replay never does.
	for i, it := range items {
		v := &verdicts[i]
		if v.state != vFollow {
			continue
		}
		w := verdicts[v.writer]
		v.state = vEcho
		v.data = closeData(it.CloseID, it.OrderID, w.item.Symbol,
			w.item.CloseQuote, w.item.BalanceChange, w.item.Margin, nil)
	}

	// The close-once guard, in one statement over the accepted subset. The rows are
	// locked, so a short count means another transaction closed one of them between
	// our read and our lock — a race the drain answers exactly.
	var flipped []uuid.UUID
	for _, id := range ordIDs {
		if _, ok := winner[id]; ok {
			flipped = append(flipped, id)
		}
	}
	if len(flipped) > 0 {
		rows, err := tx.Query(ctx, `
			UPDATE orders SET status = 'CLOSED', updated_at = $2
			 WHERE order_id = ANY($1) AND status = 'OPEN'
			 RETURNING order_id`, pguuid.ToSlice(flipped), now.UnixNano())
		if err != nil {
			return nil, noStamp, err
		}
		count := 0
		for rows.Next() {
			count++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return nil, noStamp, err
		}
		if count != len(flipped) {
			return nil, noStamp, fmt.Errorf("%w: flipped %d of %d orders", model.ErrRollback, count, len(flipped))
		}
	}

	stamped := make([]uuid.UUID, 0, len(flipped))
	if len(flipped) > 0 {
		cols := []string{
			"close_id", "order_id", "account_id", "symbol", "amount",
			"close_quote", "balance_change", "source", "created_at", "recv_at",
		}
		values := make([][]any, 0, len(flipped))
		for _, id := range flipped {
			v := verdicts[winner[id]]
			stamped = append(stamped, v.item.CloseID)
			values = append(values, []any{
				pguuid.To(v.item.CloseID), pguuid.To(v.item.OrderID), pguuid.To(v.item.Account),
				v.item.Symbol, v.item.Amount,
				toNumeric(v.item.CloseQuote), toNumeric(v.item.BalanceChange),
				v.item.Command.Source, int64(v.item.Command.Timestamp), recvNano(v.item.RecvAt),
			})
		}
		n, err := tx.CopyFrom(ctx, pgx.Identifier{"closes"}, cols, pgx.CopyFromRows(values))
		if err != nil {
			// A unique index on close_id or order_id firing here means another
			// worker wrote the close our read did not see. The drain tells a
			// redelivered close from a real double close.
			return nil, noStamp, err
		}
		if n != int64(len(flipped)) {
			return nil, noStamp, fmt.Errorf("%w: copied %d of %d closes", model.ErrRollback, n, len(flipped))
		}
	}

	// The account is credited whether or not it is still ACTIVE: the margin was
	// already taken, so refusing the PnL would destroy value.
	//
	// Balance moves by the PnL alone. Quota moves by the PnL plus the margin the
	// order had locked: a place took that margin from quota and left balance
	// untouched, so crediting it to balance too would pay the same money twice.
	credited := make(map[uuid.UUID]wire.Money, len(accIDs))
	released := make(map[uuid.UUID]wire.Money, len(accIDs))
	for _, id := range flipped {
		it := verdicts[winner[id]].item
		credited[it.Account] = credited[it.Account].Add(it.BalanceChange)
		released[it.Account] = released[it.Account].Add(it.BalanceChange.Add(it.Margin))
	}

	var batch pgx.Batch
	paid := make([]uuid.UUID, 0, len(accIDs))
	for _, id := range accIDs {
		if _, ok := credited[id]; !ok {
			continue
		}
		batch.Queue(`
			UPDATE accounts
			   SET balance = balance + $1, quota = quota + $2, updated_at = $3
			 WHERE account_id = $4
			 RETURNING balance, quota`,
			toNumeric(credited[id]), toNumeric(released[id]),
			now.UnixNano(), pguuid.To(id))
		paid = append(paid, id)
	}

	after := make(map[uuid.UUID]moneyPair, len(paid))
	if len(paid) > 0 {
		br := tx.SendBatch(ctx, &batch)
		defer br.Close()
		for _, id := range paid {
			var balance, quota pgtype.Numeric
			if err := br.QueryRow().Scan(&balance, &quota); err != nil {
				if errors.Is(err, pgx.ErrNoRows) {
					return nil, noStamp, fmt.Errorf("%w: account %s vanished mid-close", model.ErrRollback, id)
				}
				return nil, noStamp, err
			}
			m, err := moneyPairFrom(balance, quota)
			if err != nil {
				return nil, noStamp, err
			}
			after[id] = m
		}
	}

	outcomes := make([]model.Outcome, 0, len(items))
	for i := range items {
		v := verdicts[i]
		switch v.state {
		case vWrite:
			post := after[v.item.Account]
			outcomes = append(outcomes, model.OK(v.item,
				closeData(v.item.CloseID, v.item.OrderID, v.item.Symbol,
					v.item.CloseQuote, v.item.BalanceChange, v.item.Margin, &post)))
		case vEcho:
			outcomes = append(outcomes, model.OK(v.item, v.data))
		default:
			outcomes = append(outcomes, model.Rejected(v.item, v.reject))
		}
	}
	return outcomes, stampRows(commitAtCloses, stamped), nil
}

// closePrice is the price a position closes at: a long buys back at the ask, a
// short sells into the bid. Using the wrong side of the book would credit a price
// that never existed.
func closePrice(side string, q wire.Quote) (wire.Money, *wire.Reject) {
	price := q.Ask.Money
	if side == wire.SideSell {
		price = q.Bid.Money
	}
	// The open row and the close row use this same precision: calculating
	// from an 11th decimal that neither row can store fabricates PnL.
	price = wire.Scale10(price)
	if !price.IsPositive() {
		r := wire.Rejectf(wire.CodeValidation, "close quote rounds to %s", price)
		return wire.Zero, &r
	}
	return price, nil
}

// realizedPnl is what the balance gains or loses when a position closes: the move
// between the price the order opened at and the price it closes at, times the
// amount, inverted for a short. The margin is deliberately not in here — it left
// quota, not balance, so it returns to quota.
func realizedPnl(r orderRow, closeQuote wire.Money) wire.Money {
	move := closeQuote.Sub(r.Quote)
	if r.Side == wire.SideSell {
		move = move.Neg()
	}
	return move.Mul(wire.FromInt(r.Amount))
}

// ApplyAccount runs CREATE_ACCOUNT, UPDATE_BALANCE and DELETE_ACCOUNT in one
// transaction: no COPY needed, and the guard lives in each statement.
//
// Unlike places and closes, this batch is all-or-nothing. Its guards refuse for
// reasons a read cannot pre-decide — an update against an account that is not
// ACTIVE says nothing about whether the account is missing or deleted — so a
// refused statement rolls the transaction back and the drain diagnoses each item
// exactly. Account commands are provisioning, not the hot path.
func (d *DB) ApplyAccount(ctx context.Context, items []model.Item) ([]model.Outcome, error) {
	var outcomes []model.Outcome
	err := d.withTx(ctx, func(tctx context.Context, tx pgx.Tx) error {
		var err error
		outcomes, err = d.accountTx(tctx, tx, items)
		return err
	})
	if err != nil {
		return nil, err
	}
	return outcomes, nil
}

func (d *DB) accountTx(ctx context.Context, tx pgx.Tx, items []model.Item) ([]model.Outcome, error) {
	// Provisioning commands may depend on earlier commands in the batch. Use
	// the same receipt and guard logic as the drain, in the same transaction.
	outcomes := make([]model.Outcome, 0, len(items))
	for _, it := range items {
		o, _, err := d.accountOne(ctx, tx, it)
		if err != nil {
			return nil, err
		}
		if o.Status != wire.StatusOK {
			return nil, fmt.Errorf("%w: %s on account %s: %v", model.ErrRollback, it.Command.CommandType, it.Account, o.Err)
		}
		outcomes = append(outcomes, o)
	}
	return outcomes, nil
}

func refusePlace(it model.Item, r wire.Reject) placeVerdict {
	return placeVerdict{state: vRefuse, item: it, reject: r}
}

func refuseClose(it model.Item, r wire.Reject) closeVerdict {
	return closeVerdict{state: vRefuse, item: it, reject: r}
}

// lockAccounts locks every account the batch touches, in sorted order, and returns
// what each one can support. Sorted order is the deadlock rule (docs/adr/fxts_trading/0002): a
// batch that locked rows in arrival order would deadlock against a drain that locks
// one account at a time.
func lockAccounts(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]accountState, error) {
	out := make(map[uuid.UUID]accountState, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT account_id, status, quota FROM accounts
		 WHERE account_id = ANY($1) ORDER BY account_id FOR UPDATE`, pguuid.ToSlice(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var raw pgtype.UUID
		var status string
		var quota pgtype.Numeric
		if err := rows.Scan(&raw, &status, &quota); err != nil {
			return nil, err
		}
		q, err := fromNumeric(quota)
		if err != nil {
			return nil, err
		}
		out[pguuid.MustFrom(raw)] = accountState{status: status, quota: q}
	}
	return out, rows.Err()
}

// lockOrders locks the order rows a batch touches, in sorted order, and returns the
// ones that exist. Absent means "this order does not exist", which is an answer the
// batch can give without a rollback.
func lockOrders(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]orderRow, error) {
	out := make(map[uuid.UUID]orderRow, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT order_id, account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = ANY($1) ORDER BY order_id FOR UPDATE`, pguuid.ToSlice(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rawID, rawAccount pgtype.UUID
		var r orderRow
		var margin, quote pgtype.Numeric
		if err := rows.Scan(&rawID, &rawAccount, &r.Symbol, &r.Side, &r.Amount,
			&margin, &quote, &r.Status); err != nil {
			return nil, err
		}
		r.AccountID = pguuid.MustFrom(rawAccount)
		if r.Margin, err = fromNumeric(margin); err != nil {
			return nil, err
		}
		if r.Quote, err = fromNumeric(quote); err != nil {
			return nil, err
		}
		out[pguuid.MustFrom(rawID)] = r
	}
	return out, rows.Err()
}

// closeHistories reads the close rows for these orders. No lock: the order row
// above already serializes anyone closing the same position, so this read only has
// to tell a redelivered close from a second close of an already-closed order.
func closeHistories(ctx context.Context, tx pgx.Tx, ids []uuid.UUID) (map[uuid.UUID]closeRow, error) {
	out := make(map[uuid.UUID]closeRow, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	rows, err := tx.Query(ctx, `
		SELECT order_id, close_id, symbol, amount, close_quote, balance_change
		  FROM closes WHERE order_id = ANY($1) ORDER BY order_id`, pguuid.ToSlice(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var rawOrder, rawClose pgtype.UUID
		var c closeRow
		var quote, change pgtype.Numeric
		if err := rows.Scan(&rawOrder, &rawClose, &c.Symbol, &c.Amount, &quote, &change); err != nil {
			return nil, err
		}
		c.CloseID = pguuid.MustFrom(rawClose)
		if c.Quote, err = fromNumeric(quote); err != nil {
			return nil, err
		}
		if c.Change, err = fromNumeric(change); err != nil {
			return nil, err
		}
		out[pguuid.MustFrom(rawOrder)] = c
	}
	return out, rows.Err()
}
