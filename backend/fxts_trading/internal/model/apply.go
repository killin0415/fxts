package model

import (
	"errors"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// What follows is the vocabulary a command becomes once it is ready for the
// database, and the answer the database gives back. It is this service's own: the
// wire contract is fxts_common's wire package, and everything here is what a
// command turns into when it is handed to Postgres.
//
// It lives here rather than in internal/exec because both sides of the seam need
// it: the engine prepares items and reads outcomes, the repository decides them.
// Owning it here keeps that seam acyclic — exec never imports repo, and repo never
// imports exec (docs/fxts_trading/ARCHITECTURE.md).

// Kind selects which database operation an item needs.
type Kind int

const (
	KindPlace Kind = iota
	KindClose
	KindCreate
	KindUpdate
	KindDelete
)

// KindForCommand maps a command type to its database operation. CLOSE_ORDER and
// FORCE_CLOSE share one path: they differ in who may send them, not in arithmetic.
func KindForCommand(ct wire.CommandType) Kind {
	switch ct {
	case wire.PlaceOrder:
		return KindPlace
	case wire.CloseOrder, wire.ForceClose:
		return KindClose
	case wire.CreateAccount:
		return KindCreate
	case wire.UpdateBalance:
		return KindUpdate
	case wire.DeleteAccount:
		return KindDelete
	}
	return KindPlace
}

// Item is a validated command with everything the database call needs already
// computed: the price it was priced at, the margin it locks, the quote it closes
// against. Nothing downstream reads the quote cache again, so an item's outcome
// is determined entirely by the item plus the row state.
type Item struct {
	Command wire.Command
	Kind    Kind
	Account uuid.UUID

	// Published is when the broker says the command was produced. It is the start
	// of the latency the SLO is written against, which includes queue time — an
	// in-process timer cannot show you that.
	Published time.Time

	// RecvAt is when this process read the message off the broker — the other end of
	// that queue time, and what a row's recv_at records. It is not the envelope's
	// timestamp and not the commit: the three answer different questions, so they are
	// kept apart (docs/adr/fxts_trading/0018). Zero means "nobody observed it", which
	// writes NULL rather than a fabricated instant.
	RecvAt time.Time

	// PLACE_ORDER
	OrderID uuid.UUID
	Symbol  string
	Side    string
	Amount  int64
	Price   wire.Money // recorded order_quote
	Margin  wire.Money
	// A failed price lookup refuses a new order, but cannot undo a stored one.
	PriceReject *wire.Reject

	// CLOSE_ORDER / FORCE_CLOSE
	CloseID uuid.UUID
	// CloseQuote and BalanceChange are filled in by the apply, not by prepare:
	// they depend on the order row the transaction reads, which is the only
	// trustworthy source of the side, the amount and the price the order opened at.
	//
	// BalanceChange is the realized PnL only. Opening a position locks margin out
	// of quota and never touches balance, so closing must not credit the margin
	// back to balance either: it releases quota. See docs/fxts_common/MESSAGES.md.
	CloseQuote    wire.Money
	BalanceChange wire.Money

	// CREATE_ACCOUNT
	UserID  uuid.UUID
	Balance wire.Money

	// UPDATE_BALANCE
	Delta wire.Money
}

// Outcome is the resolved result of one item: durable, refused, or failed.
type Outcome struct {
	Item   Item
	Status wire.Status
	Code   wire.Code
	Err    error
	Data   any
}

// OK marks a committed command.
func OK(item Item, data any) Outcome {
	return Outcome{Item: item, Status: wire.StatusOK, Data: data}
}

// Rejected marks a business refusal: replaying it cannot succeed.
func Rejected(item Item, r wire.Reject) Outcome {
	return Outcome{Item: item, Status: wire.StatusRejected, Code: r.Code, Err: r}
}

// Failed marks an infrastructure failure after retries: replaying it may work.
func Failed(item Item, err error) Outcome {
	return Outcome{Item: item, Status: wire.StatusFailed, Code: wire.CodeInternal, Err: err}
}

// QuoteAt looks up a price at a given instant. It returns a Reject when
// there is no quote (NO_QUOTE) or the newest one is too old (QUOTE_STALE), so the
// caller can answer with the right error code rather than a generic failure.
//
// The instant is passed in because a close must be priced at the moment its
// transaction runs, not at the moment the message arrived: pricing from a
// snapshot held across a queue would credit a price that had already moved.
type QuoteAt func(symbol string, now time.Time) (wire.Quote, error)

// ErrRollback says a batch transaction was rolled back because a guard refused
// something in it. It is not an infrastructure error: the batch is replayed one
// item at a time so each command gets its own precise reason, and no retry is
// attempted.
var ErrRollback = errors.New("model: batch rolled back")
