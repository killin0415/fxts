package service

import (
	"context"
	"encoding/json"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/broker"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// fakeBindings is the account_bindings table in memory. Ownership is the whole
// point of this table, so the fake enforces it the way the SQL does: a row that
// is not the caller's answers what a missing row answers.
type fakeBindings struct {
	mu   sync.Mutex
	rows map[uuid.UUID]model.AccountBinding

	// role and status are what Owner reports about the bound user. The live value
	// matters here: a demotion or a suspension has to change what a command says
	// about itself without any token being reissued.
	role   string
	status string

	fail error // makes every call fail, to stand in for a dead pool
}

func newFakeBindings() *fakeBindings {
	return &fakeBindings{
		rows:   map[uuid.UUID]model.AccountBinding{},
		role:   model.RoleUser,
		status: model.StatusActive,
	}
}

// add seeds one binding owned by userID.
func (f *fakeBindings) add(accountID, userID uuid.UUID, alias string, created time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rows[accountID] = model.AccountBinding{
		AccountID: accountID, UserID: userID, Alias: alias,
		CreatedAt: created, UpdatedAt: created,
	}
}

func (f *fakeBindings) Bind(_ context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	return f.bind(accountID, userID, alias, false)
}
func (f *fakeBindings) EnsureBinding(_ context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	return f.bind(accountID, userID, alias, true)
}
func (f *fakeBindings) bind(accountID, userID uuid.UUID, alias string, ensure bool) (model.AccountBinding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return model.AccountBinding{}, f.fail
	}
	if _, ok := f.rows[accountID]; ok {
		return model.AccountBinding{}, repo.ErrAccountBound
	}
	// The same user may not bind two accounts under one alias, whatever the case:
	// the live index is unique on lower(alias).
	for _, other := range f.rows {
		if other.UserID == userID && strings.EqualFold(other.Alias, alias) {
			if ensure {
				return other, nil
			}
			return model.AccountBinding{}, repo.ErrAliasTaken
		}
	}
	now := time.Now()
	row := model.AccountBinding{AccountID: accountID, UserID: userID, Alias: alias, CreatedAt: now, UpdatedAt: now}
	f.rows[accountID] = row
	return row, nil
}

func (f *fakeBindings) Rename(_ context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return model.AccountBinding{}, f.fail
	}
	row, ok := f.rows[accountID]
	if !ok || row.UserID != userID {
		return model.AccountBinding{}, repo.ErrNoBinding
	}
	if f.status != model.StatusActive {
		return model.AccountBinding{}, repo.ErrUserSuspended
	}
	for id, other := range f.rows {
		// The live table's unique index is on lower(alias), so a rename collides
		// whatever the case either side was typed in.
		if id != accountID && other.UserID == userID && strings.EqualFold(other.Alias, alias) {
			return model.AccountBinding{}, repo.ErrAliasTaken
		}
	}
	row.Alias = alias
	row.UpdatedAt = time.Now()
	f.rows[accountID] = row
	return row, nil
}

func (f *fakeBindings) Get(_ context.Context, accountID, userID uuid.UUID) (model.AccountBinding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return model.AccountBinding{}, f.fail
	}
	row, ok := f.rows[accountID]
	if !ok || row.UserID != userID {
		return model.AccountBinding{}, repo.ErrNoBinding
	}
	return row, nil
}

func (f *fakeBindings) ListByUser(_ context.Context, userID uuid.UUID) ([]model.AccountBinding, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	var out []model.AccountBinding
	for _, row := range f.rows {
		if row.UserID == userID {
			out = append(out, row)
		}
	}
	// Newest first, the way the query orders: map order is random, so sorting is
	// what makes the fake answer the same shape the database does.
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

func (f *fakeBindings) Owner(_ context.Context, accountID uuid.UUID) (repo.AccountOwner, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fail != nil {
		return repo.AccountOwner{}, f.fail
	}
	row, ok := f.rows[accountID]
	if !ok {
		return repo.AccountOwner{}, repo.ErrNoBinding
	}
	return repo.AccountOwner{UserID: row.UserID, Alias: row.Alias, Role: f.role, Status: f.status}, nil
}

// fakeTrading is the three views fxts_trading publishes. It answers from maps
// rather than SQL: what these tests are about is which accounts a caller may see
// and how a page is cut, not how a view joins.
type fakeTrading struct {
	accounts map[uuid.UUID]repo.TradingAccount
	totals   map[uuid.UUID]repo.OpenTotals
	orders   []repo.TradingOrder
	orderOf  map[uuid.UUID]uuid.UUID // order id → the account that holds it

	fail error

	// lastQuery is what Orders was asked for, which is how the tests check that a
	// filter and a cursor reached the SQL layer.
	lastQuery repo.OrdersQuery
	calls     int
}

func newFakeTrading() *fakeTrading {
	return &fakeTrading{
		accounts: map[uuid.UUID]repo.TradingAccount{},
		totals:   map[uuid.UUID]repo.OpenTotals{},
		orderOf:  map[uuid.UUID]uuid.UUID{},
	}
}

func (f *fakeTrading) AccountStates(_ context.Context, ids []uuid.UUID) (map[uuid.UUID]repo.TradingAccount, error) {
	f.calls++
	if f.fail != nil {
		return nil, f.fail
	}
	out := map[uuid.UUID]repo.TradingAccount{}
	for _, id := range ids {
		if row, ok := f.accounts[id]; ok {
			row.OpenTotals = f.totals[id]
			out[id] = row
		}
	}
	return out, nil
}

func (f *fakeTrading) Orders(_ context.Context, q repo.OrdersQuery) ([]repo.TradingOrder, error) {
	f.lastQuery = q
	f.calls++
	if f.fail != nil {
		return nil, f.fail
	}
	return f.orders, nil
}

func (f *fakeTrading) OrderAccount(_ context.Context, orderID uuid.UUID) (uuid.UUID, error) {
	f.calls++
	if f.fail != nil {
		return uuid.Nil(), f.fail
	}
	accountID, ok := f.orderOf[orderID]
	if !ok {
		return uuid.Nil(), repo.ErrNoOrder
	}
	return accountID, nil
}

// fakePublisher records what would go on the topic. It never connects anywhere:
// what matters is the bytes, the key, and what happens when the broker refuses.
type fakePublisher struct {
	mu   sync.Mutex
	sent []published
	fail error
}

type published struct {
	topic string
	msg   broker.Message
	env   wire.Command
}

func (p *fakePublisher) Produce(_ context.Context, msgs []broker.Message) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.fail != nil {
		return p.fail
	}
	for _, msg := range msgs {
		env, err := wire.ParseEnvelope(msg.Value)
		if err != nil {
			return err
		}
		p.sent = append(p.sent, published{topic: msg.Topic, msg: msg, env: env})
	}
	return nil
}

// one returns the single message sent, failing the caller's test if there was not
// exactly one.
func (p *fakePublisher) one(t *testing.T) published {
	t.Helper()
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.sent) != 1 {
		t.Fatalf("publisher got %d messages, want 1", len(p.sent))
	}
	return p.sent[0]
}

// payload decodes the recorded command's payload into the type the wire carries.
func (p published) payload(t *testing.T, into any) {
	t.Helper()
	if err := json.Unmarshal(p.env.Payload, into); err != nil {
		t.Fatalf("payload does not decode: %v (%s)", err, p.env.Payload)
	}
}
