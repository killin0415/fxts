package repo

import (
	"context"
	"errors"
	"fmt"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// GatewayReader reads the three views fxts_trading publishes for this service.
// It is read-only by construction: the role behind the pool has SELECT on those
// views and nothing else, so a write here fails in the database rather than in a
// code review. See docs/adr/fxts_gateway/0002.
type GatewayReader struct {
	pool *pgxpool.Pool
}

func NewGatewayReader(db *TradingDB) *GatewayReader {
	return &GatewayReader{pool: db.Pool}
}

// TradingAccount is one gateway_accounts row. Money arrives as text with 10 fixed
// decimals, which is exactly how fxts_trading renders it in its own API: a numeric
// column cast to text keeps its declared scale, so no decimal arithmetic is needed
// here and no float ever enters the path.
type TradingAccount struct {
	OpenTotals // from the same SQL statement as balance/quota
	AccountID  uuid.UUID
	Balance    string
	Quota      string
	Status     string // 'ACTIVE' or 'DELETED', as trading stores it
	CreatedAt  int64  // Unix nanoseconds: trading's timestamps are bigints
}

// OpenTotals is the open-order count and sum from the same snapshot as the
// account state. Empty UsedMargin denotes no open positions; the service
// supplies the public API's fixed-scale zero.
type OpenTotals struct {
	OpenOrders int64
	UsedMargin string
}

// AccountStates reads the money state for a set of account ids. Ids the view has
// no row for are simply absent: an id this service bound before fxts_trading
// consumed its CREATE_ACCOUNT is not trading's problem to report, and the service
// renders it as unprovisioned.
//
// The ids are the caller's own bindings, so this is an ownership filter as much as
// a lookup: a stranger's account id is not in the set and cannot be read.
func (g *GatewayReader) AccountStates(ctx context.Context, accountIDs []uuid.UUID) (map[uuid.UUID]TradingAccount, error) {
	if len(accountIDs) == 0 {
		return map[uuid.UUID]TradingAccount{}, nil
	}
	ids := pguuid.ToSlice(accountIDs)

	rows, err := g.pool.Query(ctx,
		`SELECT a.account_id, a.balance::text, a.quota::text, a.status, a.created_at,
             coalesce(o.open_orders,0), coalesce(o.used_margin::text,'')
         FROM gateway_accounts a
         LEFT JOIN (
             SELECT account_id,count(*) AS open_orders,sum(margin) AS used_margin
             FROM gateway_orders WHERE account_id=ANY($1) AND status='OPEN' GROUP BY account_id
         ) o USING (account_id)
         WHERE a.account_id = ANY($1)`,
		ids)
	if err != nil {
		return nil, tradingErr(err)
	}
	defer rows.Close()

	out := make(map[uuid.UUID]TradingAccount, len(ids))
	for rows.Next() {
		var (
			account TradingAccount
			id      pgtype.UUID
		)
		if err := rows.Scan(&id, &account.Balance, &account.Quota, &account.Status, &account.CreatedAt, &account.OpenOrders, &account.UsedMargin); err != nil {
			return nil, tradingErr(err)
		}
		account.AccountID = pguuid.MustFrom(id)
		out[account.AccountID] = account
	}
	if err := rows.Err(); err != nil {
		return nil, tradingErr(err)
	}
	return out, nil
}

// TradingClose is the close that ended an order, from gateway_closes.
// BalanceChange is the realized PnL, the only thing the close moved in balance.
type TradingClose struct {
	CloseID       uuid.UUID
	ClosePrice    string
	BalanceChange string
	Source        string
	CreatedAt     int64
}

// TradingOrder is one gateway_orders row, with its close when it has one. A close
// joined through a LEFT JOIN leaves Close nil for an open order.
type TradingOrder struct {
	OrderID   uuid.UUID
	AccountID uuid.UUID
	Symbol    string
	Side      string
	Amount    int64
	OpenPrice string
	Margin    string
	Status    string // 'OPEN' or 'CLOSED'
	CreatedAt int64
	Close     *TradingClose
}

// OrdersQuery is a page of orders narrowed to the caller's own accounts. Statuses
// are fxts_trading's uppercase values; an empty set means "any".
//
// KeyNanos and KeyOrderID are the last row of the previous page. Orders are newest
// first, so a page continues strictly older than that pair; the zero value is the
// newest page. This is a keyset rather than an offset: trading keeps writing orders
// while a client pages, and an offset would either repeat or skip a row that moved
// underneath it.
type OrdersQuery struct {
	AccountIDs []uuid.UUID
	Symbol     string
	Statuses   []string
	KeyNanos   int64
	KeyOrderID uuid.UUID
	Limit      int
}

// Orders reads one page. It fetches nothing about users: gateway_orders has no
// identity column, because this service is the one that decides who owns what.
func (g *GatewayReader) Orders(ctx context.Context, q OrdersQuery) ([]TradingOrder, error) {
	if len(q.AccountIDs) == 0 {
		return nil, nil
	}

	rows, err := g.pool.Query(ctx, ordersSQL,
		pguuid.ToSlice(q.AccountIDs),
		q.Symbol,
		q.Statuses,
		q.KeyNanos,
		pguuid.To(q.KeyOrderID),
		q.Limit,
	)
	if err != nil {
		return nil, tradingErr(err)
	}
	defer rows.Close()

	var out []TradingOrder
	for rows.Next() {
		var (
			order      TradingOrder
			orderID    pgtype.UUID
			accountID  pgtype.UUID
			closeID    pgtype.UUID
			closePrice *string
			balance    *string
			source     *string
			closeNanos *int64
		)
		err := rows.Scan(
			&orderID, &accountID, &order.Symbol, &order.Side, &order.Amount,
			&order.OpenPrice, &order.Margin, &order.Status, &order.CreatedAt,
			&closeID, &closePrice, &balance, &source, &closeNanos,
		)
		if err != nil {
			return nil, tradingErr(err)
		}

		order.OrderID = pguuid.MustFrom(orderID)
		order.AccountID = pguuid.MustFrom(accountID)
		// The close's columns are NULL together when the LEFT JOIN found no close
		// row, which is an open order rather than a close with no numbers.
		if closeID.Valid {
			order.Close = &TradingClose{
				CloseID:       pguuid.MustFrom(closeID),
				ClosePrice:    deref(closePrice),
				BalanceChange: deref(balance),
				Source:        deref(source),
				CreatedAt:     deref(closeNanos),
			}
		}
		out = append(out, order)
	}
	if err := rows.Err(); err != nil {
		return nil, tradingErr(err)
	}
	return out, nil
}

// OrderAccount answers which account an order belongs to. It is the only way this
// service can check an order id: gateway_orders has no identity column, so the
// answer is an account id and the caller's bindings decide whether it is theirs.
// Closing someone else's order gets the same ErrNoOrder as closing one that does
// not exist. See docs/adr/fxts_gateway/0002.
func (g *GatewayReader) OrderAccount(ctx context.Context, orderID uuid.UUID) (uuid.UUID, error) {
	var (
		accountID pgtype.UUID
		err       error
	)
	err = g.pool.QueryRow(ctx,
		`SELECT account_id FROM gateway_orders WHERE order_id = $1`,
		pguuid.To(orderID)).Scan(&accountID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.UUID{}, ErrNoOrder
		}
		return uuid.UUID{}, tradingErr(err)
	}
	return pguuid.MustFrom(accountID), nil
}

// ordersSQL is the whole read: the user's accounts, optionally narrowed, paged by
// keyset. gateway_closes.order_id is unique, so the join adds at most one close.
const ordersSQL = `
	SELECT o.order_id, o.account_id, o.symbol, o.side, o.amount,
	       o.order_quote::text, o.margin::text, o.status, o.created_at,
	       c.close_id::text, c.close_quote::text, c.balance_change::text, c.source, c.created_at
	FROM gateway_orders o
	LEFT JOIN gateway_closes c ON c.order_id = o.order_id
	WHERE o.account_id = ANY($1)
	  AND ($2::text = '' OR o.symbol = $2)
	  AND ($3::text[] IS NULL OR o.status = ANY($3))
	  AND ($4::bigint = 0 OR (o.created_at, o.order_id) < ($4, $5::uuid))
	ORDER BY o.created_at DESC, o.order_id DESC
	LIMIT $6`

func deref[T any](v *T) T {
	var zero T
	if v != nil {
		zero = *v
	}
	return zero
}

// tradingErr wraps a read failure with what the reader was doing. A permission
// error here means the read-only role was not granted the views, which is a setup
// mistake rather than a request problem.
func tradingErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "42501" {
		return fmt.Errorf("%w (the read-only role needs SELECT on the gateway_* views: run "+
			"backend/fxts_trading/scripts/readonly-role.sql)", err)
	}
	return err
}
