package repo

import (
	"context"
	"errors"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_trading/internal/model"
)

// ApplyOne runs a single command in its own transaction and names the exact reason
// it failed. This is the drain path: a batch that could not resolve itself — a write
// that raced another worker, a statement that outlived its deadline, a database that
// went away — has told us nothing about which item is at fault, so each item is
// replayed here.
//
// A business refusal comes back as an Outcome with a nil error — retrying cannot
// make it succeed. Only database trouble comes back as an error, which is what the
// engine retries.
func (d *DB) ApplyOne(ctx context.Context, it model.Item, at model.QuoteAt) (model.Outcome, error) {
	inner := d.accountOne
	switch it.Kind {
	case model.KindPlace:
		inner = func(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, stamp, error) {
			return d.placeOne(ctx, tx, it)
		}
	case model.KindClose:
		inner = func(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, stamp, error) {
			return d.closeOne(ctx, tx, it, at)
		}
	}

	var st stamp
	outcome, err := d.oneTx(ctx, func(ctx context.Context, tx pgx.Tx) (model.Outcome, error) {
		var o model.Outcome
		var err error
		o, st, err = inner(ctx, tx, it)
		return o, err
	})
	if err != nil || outcome.Status != wire.StatusOK {
		return outcome, err
	}
	d.stampCommitted(ctx, st)
	return outcome, nil
}

// placeOne locks the account row first, so the quota it reads is the quota it
// writes: once the lock is held no conditional guard is needed, and a refusal comes
// back as a fact rather than as a missing row.
func (d *DB) placeOne(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, stamp, error) {
	var status string
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT status, balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`,
		pguuid.To(it.Account)).Scan(&status, &balance, &quota)
	missing := errors.Is(err, pgx.ErrNoRows)
	if err != nil && !missing {
		return model.Outcome{}, noStamp, err
	}
	// Read the natural key before today's quote, quota or status. A stored
	// success is still the answer even when another order would be refused.
	if o, e := echoOrder(ctx, tx, it); !errors.Is(e, pgx.ErrNoRows) {
		return o, noStamp, e
	}
	normalizeReservation(&it)
	if it.PriceReject != nil {
		return rejected(it, *it.PriceReject), noStamp, nil
	}
	if missing {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), noStamp, nil
	}
	if status != "ACTIVE" {
		return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is deleted", it.Account)), noStamp, nil
	}

	q, err := fromNumeric(quota)
	if err != nil {
		return model.Outcome{}, noStamp, err
	}
	if q.LessThan(it.Margin) {
		return rejected(it, wire.Rejectf(wire.CodeInsufficientQuota,
			"quota %s below margin %s", q, it.Margin)), noStamp, nil
	}

	at := int64(it.Command.Timestamp)
	tag, err := tx.Exec(ctx, `
		INSERT INTO orders (order_id, account_id, symbol, side, amount,
			order_quote, margin, status, created_at, updated_at, recv_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, 'OPEN', $8, $8, $9)
		ON CONFLICT (order_id) DO NOTHING`,
		pguuid.To(it.OrderID), pguuid.To(it.Account), it.Symbol, it.Side, it.Amount,
		toNumeric(it.Price), toNumeric(it.Margin), at, recvNano(it.RecvAt))
	if err != nil {
		return model.Outcome{}, noStamp, err
	}
	if tag.RowsAffected() == 0 {
		o, err := echoOrder(ctx, tx, it)
		return o, noStamp, err
	}

	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET quota = quota - $1, updated_at = $2
		 WHERE account_id = $3 RETURNING balance, quota`,
		toNumeric(it.Margin), time.Now().UnixNano(), pguuid.To(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return model.Outcome{}, noStamp, err
	}
	if _, err := moneyPairFrom(afterBalance, afterQuota); err != nil {
		return model.Outcome{}, noStamp, err
	}
	return model.OK(it, placeData(it.OrderID, it.Symbol, it.Side, it.Amount, it.Price, it.Margin)),
		stampRows(commitAtOrders, []uuid.UUID{it.OrderID}), nil
}

// echoOrder answers a redelivered PLACE_ORDER. The row already exists, so the
// original command succeeded; if it matches field for field we report success
// again rather than pretending the retry is a new order. Anything else is a real id
// collision, which no amount of replaying resolves.
//
// A replay writes nothing, so the transaction is rolled back by oneTx either way:
// the answer comes from the row the first attempt committed.
func echoOrder(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var rawAccount pgtype.UUID
	var symbol, side string
	var amount int64
	var quote, margin pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, order_quote, margin
		  FROM orders WHERE order_id = $1`, pguuid.To(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &quote, &margin)
	if err != nil {
		return model.Outcome{}, err
	}
	if pguuid.MustFrom(rawAccount) != it.Account || symbol != it.Symbol ||
		side != it.Side || amount != it.Amount {
		return rejected(it, wire.Rejectf(wire.CodeOrderConflict,
			"order %s already exists with different fields", it.OrderID)), nil
	}
	price, err := fromNumeric(quote)
	if err != nil {
		return model.Outcome{}, err
	}
	m, err := fromNumeric(margin)
	if err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, placeData(it.OrderID, symbol, side, amount, price, m)), nil
}

// closeOne locks the account row and then the order row — the same order placeOne
// and the batch path take them in. Two paths acquiring the same two rows in
// opposite orders is exactly how a deadlock appears under load, and 40P01 costs a
// retry.
//
// A close credits a DELETED account too: the margin was already taken, so refusing
// the credit would destroy value. Hence no status guard on the account.
func (d *DB) closeOne(ctx context.Context, tx pgx.Tx, it model.Item, at model.QuoteAt) (model.Outcome, stamp, error) {
	var balance, quota pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT balance, quota FROM accounts WHERE account_id = $1 FOR UPDATE`, pguuid.To(it.Account)).
		Scan(&balance, &quota)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound,
			"account %s does not exist", it.Account)), noStamp, nil
	}
	if err != nil {
		return model.Outcome{}, noStamp, err
	}

	var rawAccount pgtype.UUID
	var symbol, side, status string
	var amount int64
	var margin, openQuote pgtype.Numeric
	err = tx.QueryRow(ctx, `
		SELECT account_id, symbol, side, amount, margin, order_quote, status
		  FROM orders WHERE order_id = $1 FOR UPDATE`, pguuid.To(it.OrderID)).
		Scan(&rawAccount, &symbol, &side, &amount, &margin, &openQuote, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s does not exist", it.OrderID)), noStamp, nil
	}
	if err != nil {
		return model.Outcome{}, noStamp, err
	}

	accountID := pguuid.MustFrom(rawAccount)
	if accountID != it.Account {
		return rejected(it, wire.Rejectf(wire.CodeOrderConflict,
			"order %s belongs to account %s, not %s", it.OrderID, accountID, it.Account)), noStamp, nil
	}

	r := orderRow{AccountID: accountID, Symbol: symbol, Side: side, Amount: amount}
	if r.Margin, err = fromNumeric(margin); err != nil {
		return model.Outcome{}, noStamp, err
	}
	if r.Quote, err = fromNumeric(openQuote); err != nil {
		return model.Outcome{}, noStamp, err
	}
	// The row, not the payload, decides the arithmetic from here on.
	it.Symbol, it.Side, it.Amount, it.Margin = symbol, side, amount, r.Margin

	if status != "OPEN" {
		o, err := echoClose(ctx, tx, it)
		return o, noStamp, err
	}

	now := time.Now()
	quote, err := at(symbol, now)
	if err != nil {
		return rejected(it, rejectFromErr(err)), noStamp, nil
	}
	price, refusal := closePrice(side, quote)
	if refusal != nil {
		return rejected(it, *refusal), noStamp, nil
	}
	it.CloseQuote = price
	it.BalanceChange = realizedPnl(r, it.CloseQuote)

	tag, err := tx.Exec(ctx, `
		INSERT INTO closes (close_id, order_id, account_id, symbol, amount,
			close_quote, balance_change, source, created_at, recv_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
		ON CONFLICT (close_id) DO NOTHING`,
		pguuid.To(it.CloseID), pguuid.To(it.OrderID), pguuid.To(it.Account), symbol, amount,
		toNumeric(it.CloseQuote), toNumeric(it.BalanceChange),
		it.Command.Source, int64(it.Command.Timestamp), recvNano(it.RecvAt))
	if err != nil {
		// The other unique index, on order_id, can fire here: a different close_id
		// closing an order that is already closed. That is a business answer, not
		// something a retry fixes.
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
				"order %s was closed by a different close_id", it.OrderID)), noStamp, nil
		}
		return model.Outcome{}, noStamp, err
	}
	if tag.RowsAffected() == 0 {
		o, err := echoClose(ctx, tx, it)
		return o, noStamp, err
	}

	// The order row is locked, so this cannot fail to find it.
	if _, err := tx.Exec(ctx, `
		UPDATE orders SET status = 'CLOSED', updated_at = $2 WHERE order_id = $1`,
		pguuid.To(it.OrderID), now.UnixNano()); err != nil {
		return model.Outcome{}, noStamp, err
	}

	// Balance takes the PnL; quota takes the PnL plus the released margin. See the
	// same split in the batch path, and docs/fxts_common/MESSAGES.md for why they differ.
	var afterBalance, afterQuota pgtype.Numeric
	if err := tx.QueryRow(ctx, `
		UPDATE accounts SET balance = balance + $1, quota = quota + $2, updated_at = $3
		 WHERE account_id = $4 RETURNING balance, quota`,
		toNumeric(it.BalanceChange),
		toNumeric(it.BalanceChange.Add(it.Margin)),
		now.UnixNano(), pguuid.To(it.Account)).
		Scan(&afterBalance, &afterQuota); err != nil {
		return model.Outcome{}, noStamp, err
	}
	post, err := moneyPairFrom(afterBalance, afterQuota)
	if err != nil {
		return model.Outcome{}, noStamp, err
	}
	return model.OK(it, closeData(it.CloseID, it.OrderID, it.Symbol,
			it.CloseQuote, it.BalanceChange, it.Margin, &post)),
		stampRows(commitAtCloses, []uuid.UUID{it.CloseID}), nil
}

// echoClose is the replay answer for a close: the order is already CLOSED, so the
// only question left is whether this is the same close arriving twice.
func echoClose(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var rawClose pgtype.UUID
	var symbol string
	var amount int64
	var quote, change pgtype.Numeric
	err := tx.QueryRow(ctx, `
		SELECT close_id, symbol, amount, close_quote, balance_change
		  FROM closes WHERE order_id = $1`, pguuid.To(it.OrderID)).
		Scan(&rawClose, &symbol, &amount, &quote, &change)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s is closed and has no close row", it.OrderID)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	closeID := pguuid.MustFrom(rawClose)
	if closeID != it.CloseID {
		return rejected(it, wire.Rejectf(wire.CodeOrderNotOpen,
			"order %s was closed by %s, not %s", it.OrderID, closeID, it.CloseID)), nil
	}
	q, err := fromNumeric(quote)
	if err != nil {
		return model.Outcome{}, err
	}
	c, err := fromNumeric(change)
	if err != nil {
		return model.Outcome{}, err
	}
	// The stored row is the truth about what was credited, so it is what we report:
	// a replay must not claim a different number than the first attempt.
	return model.OK(it, closeData(closeID, it.OrderID, symbol, q, c, it.Margin, nil)), nil
}

// accountOne applies an account command with the same guards and receipt
// semantics in both a full batch and its single-item drain.
//
// It earns no stamp: an account row is state that several commands move, not a row
// one command created, so there is nothing here that a commit_at could describe.
func (d *DB) accountOne(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, stamp, error) {
	now := time.Now().UnixNano()
	var balance, quota pgtype.Numeric
	var duplicate bool

	switch it.Kind {
	case model.KindCreate:
		var rawUser pgtype.UUID
		err := tx.QueryRow(ctx, `
            INSERT INTO accounts (account_id, user_id, balance, quota, status, created_at, updated_at)
            VALUES ($1, $2, $3, $3, 'ACTIVE', $4, $4)
            ON CONFLICT (account_id) DO NOTHING
            RETURNING user_id, balance, quota`,
			pguuid.To(it.Account), pguuid.To(it.UserID), toNumeric(it.Balance), int64(it.Command.Timestamp)).
			Scan(&rawUser, &balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			// A fresh READ COMMITTED statement sees the winner even when
			// the insert waited for a concurrently created row.
			duplicate = true
			err = tx.QueryRow(ctx, `SELECT user_id, balance, quota FROM accounts WHERE account_id=$1`, pguuid.To(it.Account)).
				Scan(&rawUser, &balance, &quota)
		}
		if err != nil {
			return model.Outcome{}, noStamp, err
		}
		if userID := pguuid.MustFrom(rawUser); userID != it.UserID {
			return rejected(it, wire.Rejectf(wire.CodeValidation,
				"account %s already belongs to user %s", it.Account, userID)), noStamp, nil
		}

	case model.KindUpdate:
		o, err := d.applyMovement(ctx, tx, it, now)
		return o, noStamp, err

	case model.KindDelete:
		// Only open orders block a deletion. Closes are history, and refusing them
		// would mean an account that ever traded could never be removed.
		// At READ COMMITTED a subquery in an UPDATE uses that statement's
		// snapshot, even if the UPDATE waits for a concurrent placement.
		// Take the account lock separately; the next statement then sees
		// any OPEN row the placement committed before releasing that lock.
		var status string
		err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1 FOR UPDATE`, pguuid.To(it.Account)).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), noStamp, nil
		}
		if err != nil {
			return model.Outcome{}, noStamp, err
		}
		if status != "ACTIVE" {
			return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is already deleted", it.Account)), noStamp, nil
		}
		err = tx.QueryRow(ctx, `
			UPDATE accounts SET status = 'DELETED', updated_at = $2
			 WHERE account_id = $1 AND status = 'ACTIVE'
			   AND NOT EXISTS (
			       SELECT 1 FROM orders
			        WHERE orders.account_id = accounts.account_id
			          AND orders.status = 'OPEN')
			 RETURNING balance, quota`,
			pguuid.To(it.Account), now).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return rejected(it, wire.Rejectf(wire.CodeAccountHasOrders, "account %s has open orders", it.Account)), noStamp, nil
		}
		if err != nil {
			return model.Outcome{}, noStamp, err
		}
	}

	post, err := moneyPairFrom(balance, quota)
	if err != nil {
		return model.Outcome{}, noStamp, err
	}
	return model.OK(it, accountData(it.Account, post, it, duplicate)), noStamp, nil
}

// diagnoseMissing says which guard refused an account command. The single
// conditional statement cannot tell us, and "account not found" versus "account
// deleted" are different answers for the sender.
func (d *DB) diagnoseMissing(ctx context.Context, tx pgx.Tx, it model.Item) (model.Outcome, error) {
	var status string
	err := tx.QueryRow(ctx, `SELECT status FROM accounts WHERE account_id = $1`,
		pguuid.To(it.Account)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return rejected(it, wire.Rejectf(wire.CodeAccountNotFound, "account %s does not exist", it.Account)), nil
	}
	if err != nil {
		return model.Outcome{}, err
	}
	return rejected(it, wire.Rejectf(wire.CodeAccountDeleted, "account %s is deleted", it.Account)), nil
}

func rejected(it model.Item, r wire.Reject) model.Outcome {
	return model.Rejected(it, r)
}

// rejectFromErr turns a quote-lookup failure into the rejection it describes: the
// cache reports NO_QUOTE and QUOTE_STALE as typed rejections, and anything else is
// our bug, which is closest to VALIDATION.
func rejectFromErr(err error) wire.Reject {
	var r wire.Reject
	if errors.As(err, &r) {
		return r
	}
	return wire.Reject{Code: wire.CodeValidation, Message: err.Error()}
}
