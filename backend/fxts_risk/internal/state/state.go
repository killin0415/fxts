// Package state is the in-memory account view: what this process believes about
// every account, between reconciles.
//
// One goroutine owns a View. Nothing in this package is safe for concurrent use,
// and nothing needs to be: the engine's owner goroutine is the only reader and the
// only writer, which is what keeps a decision from being made against a half
// applied batch. See docs/adr/fxts_risk/0001.
//
// Full and account-scoped snapshots read balances and positions from trading's
// database. Trade notifications request a refresh rather than supplying a second
// source of balances. A pending close marker is different — it is this process's own note that it asked
// for a close, and it survives a reconcile because the database does not know
// what the engine is waiting for.
package state

import (
	"sort"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"

	"fxts_risk/internal/repo"
)

// Position is one open position as this process holds it. There are no partial
// closes in this family, so a row is a whole position and an order_id is the
// position's identity. Side carries wire.SideBuy or wire.SideSell — the sides the
// contract defines and the database's CHECK mirrors, read straight from the view.
type Position struct {
	OrderID uuid.UUID
	Symbol  string
	Side    string
	Amount  int64
	Quote   wire.Money
	Margin  wire.Money
}

// Account is one account's money state plus what it holds.
//
// Known distinguishes an actual balance, including zero, from an incomplete
// in-memory account. Both scoped and full authoritative reads supply a balance.
type Account struct {
	ID      uuid.UUID
	Known   bool
	Balance wire.Money
	// Quota is the read-side invariant check, never a stop-out input.
	Quota     wire.Money
	Status    string
	Positions map[uuid.UUID]Position
}

// UsedMargin is the margin locked by everything this account holds. Zero means
// there is nothing to divide by, so there is no Margin Level and no Stop-out.
func (a *Account) UsedMargin() wire.Money {
	total := wire.Zero
	for _, p := range a.Positions {
		total = total.Add(p.Margin)
	}
	return total
}

// Drift is one account whose quota does not match the invariant
// quota = balance − Σ margin. It is reported, never repaired: this service has no
// write path, and a mismatch is trading's business to notice.
type Drift struct {
	Account  uuid.UUID
	Expected wire.Money
	Actual   wire.Money
}

// View is the account view plus the index and bookkeeping the engine needs.
type View struct {
	accounts map[uuid.UUID]*Account
	// bySymbol is why a quote batch only re-decides the accounts that could have
	// moved: prices arrive for symbols, and a full pass over the book on every
	// batch is work that changes nothing for everyone else.
	bySymbol map[string]map[uuid.UUID]bool

	// pending is this process's note that a close has been asked for: keyed by
	// order_id, because one order can only ever be closed once.
	pending map[uuid.UUID]*Pending
	// A scoped refresh can retire all vanished claims without traversing the
	// rest of the book, including a claim whose position is already absent.
	claimsByAccount map[uuid.UUID]map[uuid.UUID]bool
}

// Pending is the engine's claim on one position.
//
// CloseID is reused across retries of the same decision and replaced only when
// the attempts run out: trading records closes by close_id and answers a repeat of
// the same one as a replay. Attempts counts publishes this process has made for
// that close_id.
//
// Next is the earliest moment the claim may be acted on again. Publishing sets it
// one ClosePendingTTL out — that window is trading's answer arriving — and a
// retriable refusal clears it, so the next pass can retry promptly.
type Pending struct {
	AccountID uuid.UUID
	OrderID   uuid.UUID
	CloseID   uuid.UUID
	Attempts  int
	Since     time.Time
	Next      time.Time
	// Exhausted marks a close_id that used up CLOSE_MAX_ATTEMPTS. The next time
	// this claim is acted on it is released, so the position is asked for again
	// with a fresh close_id rather than a replay trading would answer with the
	// refusal it already gave.
	Exhausted bool
	// Refused is the code of the last refusal, so a retry is a decision rather
	// than a guess about whether trading will answer differently.
	Refused wire.Code
}

func New() *View {
	return &View{
		accounts:        make(map[uuid.UUID]*Account),
		bySymbol:        make(map[string]map[uuid.UUID]bool),
		pending:         make(map[uuid.UUID]*Pending),
		claimsByAccount: make(map[uuid.UUID]map[uuid.UUID]bool),
	}
}

// Account returns the account this process holds for an id, reporting false when
// it has never been told about it.
func (v *View) Account(id uuid.UUID) (*Account, bool) {
	a, ok := v.accounts[id]
	return a, ok
}

// AccountOrNil returns the current account, or nil when it is not in the book.
func (v *View) AccountOrNil(id uuid.UUID) *Account { return v.accounts[id] }

// Accounts is every account, sorted by id. Sorted so a tick's log and metrics
// read the same order run to run.
func (v *View) Accounts() []*Account {
	out := make([]*Account, 0, len(v.accounts))
	for _, a := range v.accounts {
		out = append(out, a)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// Count reports how many accounts are held, which is the size of the book this
// process is watching.
func (v *View) Count() int { return len(v.accounts) }

// ForSymbols returns the accounts holding any of these symbols. An index, not a
// scan: a quote batch names a handful of symbols and the accounts that could have
// moved are only theirs.
func (v *View) ForSymbols(symbols []string) []*Account {
	seen := make(map[uuid.UUID]bool)
	out := make([]*Account, 0)
	for _, s := range symbols {
		for id := range v.bySymbol[s] {
			if !seen[id] {
				seen[id] = true
				if a, ok := v.accounts[id]; ok {
					out = append(out, a)
				}
			}
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID.Compare(out[j].ID) < 0 })
	return out
}

// Claim starts a close decision for an order, or reports the pending one that is
// already there. The caller decides what to do with an existing claim: a retriable
// refusal means retry, an unanswered one means wait for the TTL.
func (v *View) Claim(accountID, orderID uuid.UUID, at time.Time) *Pending {
	if p, ok := v.pending[orderID]; ok {
		return p
	}
	p := &Pending{AccountID: accountID, OrderID: orderID, CloseID: uuid.NewV7(), Since: at}
	v.pending[orderID] = p
	if v.claimsByAccount[accountID] == nil {
		v.claimsByAccount[accountID] = make(map[uuid.UUID]bool)
	}
	v.claimsByAccount[accountID][orderID] = true
	return p
}

// PendingFor returns the claim on an order.
func (v *View) PendingFor(orderID uuid.UUID) (*Pending, bool) {
	p, ok := v.pending[orderID]
	return p, ok
}

// Release drops a claim, so the position can be decided again with a fresh
// close_id on a later tick.
func (v *View) Release(orderID uuid.UUID) {
	if p := v.pending[orderID]; p != nil {
		set := v.claimsByAccount[p.AccountID]
		delete(set, orderID)
		if len(set) == 0 {
			delete(v.claimsByAccount, p.AccountID)
		}
		delete(v.pending, orderID)
	}
}

// PendingCount reports how many closes are outstanding.
func (v *View) PendingCount() int { return len(v.pending) }

// Replace installs a snapshot as truth: every account and every open position
// this process should believe in, replacing whatever it held.
//
// Rows the database no longer has are dropped, which is what closes an account an
// operator deleted out of the watch set. Claims survive when their order is still
// open, because the database has no column for what the engine is waiting on —
// clearing them on every reconcile would re-ask for the same close forever.
func (v *View) Replace(snap repo.Snapshot) []Drift {
	return v.ReplaceExcept(snap, nil)
}

// ReplaceExcept retains accounts protected by the owner from an older full read.
func (v *View) ReplaceExcept(snap repo.Snapshot, keep map[uuid.UUID]bool) []Drift {
	accounts, drift := accountsFromRows(snap, func(id uuid.UUID) bool { return !keep[id] })
	for id := range keep {
		if a := v.accounts[id]; a != nil {
			accounts[id] = a
		}
	}
	v.accounts = accounts
	v.bySymbol = make(map[string]map[uuid.UUID]bool)
	for _, a := range accounts {
		v.indexAccount(a)
	}
	for orderID, p := range v.pending {
		if !hasOrder(accounts[p.AccountID], orderID) {
			v.Release(orderID)
		}
	}
	return drift
}

// ReplaceAccounts installs an authoritative result only for ids. Absence is
// meaningful: a missing account/position is removed even when no rows returned.
// The work scales with the scoped rows, their old positions and their claims;
// no complete account, symbol or pending map is traversed.
func (v *View) ReplaceAccounts(snap repo.Snapshot, ids []uuid.UUID) []Drift {
	if len(ids) == 0 {
		return nil
	}
	want := make(map[uuid.UUID]bool, len(ids))
	for _, id := range ids {
		want[id] = true
	}
	next, drift := accountsFromRows(snap, func(id uuid.UUID) bool { return want[id] })
	for id := range want {
		if old := v.accounts[id]; old != nil {
			for _, p := range old.Positions {
				set := v.bySymbol[p.Symbol]
				delete(set, id)
				if len(set) == 0 {
					delete(v.bySymbol, p.Symbol)
				}
			}
		}
		a := next[id]
		for orderID := range v.claimsByAccount[id] {
			if !hasOrder(a, orderID) {
				v.Release(orderID)
			}
		}
		if a == nil {
			delete(v.accounts, id)
			continue
		}
		v.accounts[id] = a
		v.indexAccount(a)
	}
	return drift
}

func hasOrder(a *Account, id uuid.UUID) bool {
	if a == nil {
		return false
	}
	_, ok := a.Positions[id]
	return ok
}
func (v *View) indexAccount(a *Account) {
	for _, p := range a.Positions {
		if v.bySymbol[p.Symbol] == nil {
			v.bySymbol[p.Symbol] = make(map[uuid.UUID]bool)
		}
		v.bySymbol[p.Symbol][a.ID] = true
	}
}

func accountsFromRows(snap repo.Snapshot, include func(uuid.UUID) bool) (map[uuid.UUID]*Account, []Drift) {
	accounts := make(map[uuid.UUID]*Account, len(snap.Accounts))
	for _, row := range snap.Accounts {
		if include(row.AccountID) {
			accounts[row.AccountID] = &Account{ID: row.AccountID, Known: true, Balance: row.Balance, Quota: row.Quota,
				Status: row.Status, Positions: make(map[uuid.UUID]Position)}
		}
	}
	for _, row := range snap.Orders {
		a := accounts[row.AccountID]
		if a == nil {
			continue
		}
		a.Positions[row.OrderID] = Position{OrderID: row.OrderID, Symbol: row.Symbol, Side: row.Side,
			Amount: row.Amount, Quote: row.Quote, Margin: row.Margin}
	}
	var drift []Drift
	for _, a := range accounts {
		expected := a.Balance.Sub(a.UsedMargin())
		if !expected.Equal(a.Quota) {
			drift = append(drift, Drift{Account: a.ID, Expected: expected, Actual: a.Quota})
		}
	}
	sort.Slice(drift, func(i, j int) bool { return drift[i].Account.Compare(drift[j].Account) < 0 })
	return accounts, drift
}

// AddAccount sets the known balance of an in-memory account. The risk owner
// installs database results via ReplaceAccounts, never via a balance event.
func (v *View) AddAccount(id uuid.UUID, balance, quota wire.Money, status string) {
	a, ok := v.accounts[id]
	if !ok {
		a = &Account{ID: id, Positions: make(map[uuid.UUID]Position)}
		v.accounts[id] = a
	}
	a.Known = true
	a.Balance = balance
	a.Quota = quota
	if status != "" {
		a.Status = status
	}
}

// AddPosition attaches a position without inventing a missing balance.
func (v *View) AddPosition(accountID uuid.UUID, p Position) {
	a, ok := v.accounts[accountID]
	if !ok {
		a = &Account{ID: accountID, Positions: make(map[uuid.UUID]Position)}
		v.accounts[accountID] = a
	}
	if a.Positions == nil {
		a.Positions = make(map[uuid.UUID]Position)
	}
	a.Positions[p.OrderID] = p
	if v.bySymbol[p.Symbol] == nil {
		v.bySymbol[p.Symbol] = make(map[uuid.UUID]bool)
	}
	v.bySymbol[p.Symbol][accountID] = true
}

// ClosePosition removes a held position and applies a supplied change to its
// known balance. Do not feed it broker events: a delta can already be reflected
// in an authoritative snapshot.
func (v *View) ClosePosition(accountID, orderID uuid.UUID, change wire.Money) {
	a, ok := v.accounts[accountID]
	if !ok {
		return
	}
	p, ok := a.Positions[orderID]
	if !ok {
		return
	}
	delete(a.Positions, orderID)
	v.unindex(a, p.Symbol)
	v.Release(orderID)
	if a.Known {
		a.Balance = a.Balance.Add(change)
		a.Quota = wire.Zero // the reconcile re-reads it; until then it is unknown
	}
}

// DropPosition forgets a position trading says cannot be closed — ORDER_NOT_OPEN
// or ORDER_CONFLICT. Trading's answer is truth about that order, so keeping it in
// the view would mean deciding a Stop-out against something that is already gone.
func (v *View) DropPosition(accountID, orderID uuid.UUID) {
	a, ok := v.accounts[accountID]
	if !ok {
		return
	}
	p, ok := a.Positions[orderID]
	if !ok {
		return
	}
	delete(a.Positions, orderID)
	v.unindex(a, p.Symbol)
	v.Release(orderID)
}

// unindex removes an account from a symbol's set, and only once it holds no other
// position of that symbol. An account that closes one of two EURUSD positions is
// still an account a EURUSD price moves, and dropping its index entry there would
// quietly stop deciding it until the next reconcile.
func (v *View) unindex(a *Account, symbol string) {
	set, ok := v.bySymbol[symbol]
	if !ok {
		return
	}
	for _, p := range a.Positions {
		if p.Symbol == symbol {
			return
		}
	}
	delete(set, a.ID)
	if len(set) == 0 {
		delete(v.bySymbol, symbol)
	}
}

// ForgetAccount removes an in-memory account and its positions.
func (v *View) ForgetAccount(id uuid.UUID) {
	a, ok := v.accounts[id]
	if !ok {
		return
	}
	for orderID := range a.Positions {
		v.Release(orderID)
	}
	for symbol, set := range v.bySymbol {
		delete(set, id)
		if len(set) == 0 {
			delete(v.bySymbol, symbol)
		}
	}
	delete(v.accounts, id)
}

// Balance is the account's Balance, and whether this process knows it. Callers
// that decide must not use the returned zero when Known is false — that is the
// whole content of the Unknown account rule.
func (a *Account) BalanceOrZero() (wire.Money, bool) {
	if !a.Known {
		return wire.Zero, false
	}
	return a.Balance, true
}
