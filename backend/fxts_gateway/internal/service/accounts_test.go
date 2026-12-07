package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
	"uuid"

	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
)

// accountWith seeds one account user owns, and gives fxts_trading a row for it.
// created is the binding's own timestamp, which is what the API answers with.
func accountWith(t *testing.T, user uuid.UUID, bindings *fakeBindings, trading *fakeTrading, alias string, created time.Time) uuid.UUID {
	t.Helper()
	accountID := uuid.New()
	bindings.add(accountID, user, alias, created)
	trading.accounts[accountID] = repo.TradingAccount{
		AccountID: accountID,
		Balance:   "1000.0000000000",
		Quota:     "5000.0000000000",
		Status:    "ACTIVE",
		CreatedAt: created.Add(-time.Hour).UnixNano(), // trading's own row time, never the API's
	}
	trading.totals[accountID] = repo.OpenTotals{OpenOrders: 2, UsedMargin: "120.5000000000"}
	return accountID
}

func TestAccountsList(t *testing.T) {
	user := uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	created := time.Date(2026, 3, 2, 1, 0, 0, 0, time.UTC)

	accountID := accountWith(t, user, bindings, trading, "Main account", created)
	accounts := NewAccounts(bindings, trading)

	list, err := accounts.List(context.Background(), user, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("got %d accounts, want 1", len(list.Items))
	}
	item := list.Items[0]
	if item.AccountID != accountID.String() || item.Alias != "Main account" || item.Status != model.AccountActive {
		t.Errorf("item = %+v, want the caller's own alias and a lowercase status", item)
	}
	if !item.Provisioned {
		t.Error("provisioned = false for an account fxts_trading has a row for")
	}
	// created_at is when this service attached the account to its user, not the
	// trading row's timestamp: the two databases agree only on the id.
	if !item.CreatedAt.Equal(created) {
		t.Errorf("created_at = %v, want the binding's %v", item.CreatedAt, created)
	}
	if derefString(item.Balance) != "1000.0000000000" || derefString(item.Quota) != "5000.0000000000" {
		t.Errorf("balance/quota = %v/%v, want trading's decimals untouched", item.Balance, item.Quota)
	}
	if derefString(item.UsedMargin) != "120.5000000000" || derefInt(item.OpenOrders) != 2 {
		t.Errorf("used_margin/open_orders = %v/%v", item.UsedMargin, item.OpenOrders)
	}
}

// TestAccountsListReportsZeroMargin: trading publishes orders, not aggregates, so
// an account with nothing open has no aggregate row at all. The empty string a
// missing row would render is not a money value, and a caller that parses money
// cannot tell it from a bad producer (`docs/adr/fxts_gateway/0017`).
func TestAccountsListReportsZeroMargin(t *testing.T) {
	user := uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	created := time.Date(2026, 3, 2, 1, 0, 0, 0, time.UTC)

	accountID := accountWith(t, user, bindings, trading, "Nothing open", created)
	delete(trading.totals, accountID)

	list, err := NewAccounts(bindings, trading).List(context.Background(), user, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Items) != 1 {
		t.Fatalf("got %d accounts, want 1", len(list.Items))
	}
	item := list.Items[0]
	if got := derefString(item.UsedMargin); got != "0.0000000000" {
		t.Errorf("used_margin = %q, want the contract's zero at its fixed 10 decimals", got)
	}
	if derefInt(item.OpenOrders) != 0 {
		t.Errorf("open_orders = %d, want 0", derefInt(item.OpenOrders))
	}
	if item.Balance == nil || item.Quota == nil {
		t.Error("balance/quota disappeared for an account fxts_trading has a row for")
	}
	if !item.Provisioned {
		t.Error("provisioned = false for an account fxts_trading has a row for")
	}
}

// TestAccountsListIsNewestFirst: a user with several accounts sees the newest one
// first, which is the order the query gives and the only one worth pinning.
func TestAccountsListIsNewestFirst(t *testing.T) {
	user := uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	base := time.Now()

	for i, alias := range []string{"first", "second", "third"} {
		id := uuid.New()
		bindings.add(id, user, alias, base.Add(time.Duration(i)*time.Hour))
	}
	list, err := NewAccounts(bindings, trading).List(context.Background(), user, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	got := []string{}
	for _, item := range list.Items {
		got = append(got, item.Alias)
	}
	if strings.Join(got, ",") != "third,second,first" {
		t.Errorf("aliases = %v, want newest first", got)
	}
}

// TestAccountsListBeforeTradingHasTheAccount: an account bound here whose
// CREATE_ACCOUNT has not been consumed yet is listed, with null money fields and
// provisioned false. Zero would be a balance someone could believe.
func TestAccountsListBeforeTradingHasTheAccount(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Waiting", time.Now())

	list, err := NewAccounts(bindings, trading).List(context.Background(), user, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	item := list.Items[0]
	if item.Provisioned {
		t.Error("provisioned = true for an account fxts_trading has no row for")
	}
	if item.Status != model.AccountActive {
		t.Errorf("status = %q, want active: nothing has happened to it yet", item.Status)
	}
	if item.Balance != nil || item.Quota != nil || item.UsedMargin != nil || item.OpenOrders != nil {
		t.Errorf("an unprovisioned account invented money: %+v", item)
	}

	body, err := json.Marshal(list)
	mustNotErr(t, err)
	for _, want := range []string{`"balance":null`, `"quota":null`, `"used_margin":null`, `"open_orders":null`, `"provisioned":false`} {
		if !strings.Contains(string(body), want) {
			t.Errorf("body lacks %s: %s", want, body)
		}
	}
	if strings.Contains(string(body), "0.0000") {
		t.Errorf("an unprovisioned account invented money: %s", body)
	}
}

// TestAccountsListHidesDeletedUnlessAsked: a deleted account is not something a
// client wants in the default list, while GET /orders keeps its history either way.
func TestAccountsListHidesDeletedUnlessAsked(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Old", time.Now())
	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Balance: "0.0000000000", Quota: "0.0000000000", Status: "DELETED"}

	accounts := NewAccounts(bindings, trading)

	list, err := accounts.List(context.Background(), user, false)
	mustNotErr(t, err)
	if len(list.Items) != 0 {
		t.Errorf("a deleted account appeared in the default list: %+v", list.Items[0])
	}
	if list.Items == nil {
		t.Error("items is null, want an empty array")
	}

	list, err = accounts.List(context.Background(), user, true)
	mustNotErr(t, err)
	if len(list.Items) != 1 {
		t.Fatalf("with include_deleted there are %d accounts, want 1", len(list.Items))
	}
	item := list.Items[0]
	if item.Status != model.AccountDeleted || !item.Provisioned {
		t.Errorf("item = %+v, want status deleted and provisioned", item)
	}
	// A deleted account still reports what it held: zero is not the same as absent.
	if derefString(item.Balance) != "0.0000000000" {
		t.Errorf("balance = %v, want the last balance the account had", item.Balance)
	}
}

// TestAccountsListWithoutAccounts: a user who has never been given an account has
// an empty list, not an error, and fxts_trading is not asked anything.
func TestAccountsListWithoutAccounts(t *testing.T) {
	bindings, trading := newFakeBindings(), newFakeTrading()

	list, err := NewAccounts(bindings, trading).List(context.Background(), uuid.New(), false)
	mustNotErr(t, err)
	if list.Items == nil || len(list.Items) != 0 {
		t.Errorf("items = %v, want an empty array", list.Items)
	}
	if trading.calls != 0 {
		t.Errorf("fxts_trading was asked %d times for a user with no accounts, want 0", trading.calls)
	}
}

func TestAccountsListWhenEitherDatabaseIsDown(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()

	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.fail = errors.New("pool: exhausted")
	if _, err := NewAccounts(bindings, trading).List(context.Background(), user, false); err == nil {
		t.Error("List with its own database down succeeded, want an error")
	}

	bindings, trading = newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Main", time.Now())
	trading.fail = errors.New("connection refused")
	_, err := NewAccounts(bindings, trading).List(context.Background(), user, false)
	if !is(err, ErrTradingDown) {
		t.Errorf("List with the view unreachable = %v, want ErrTradingDown", err)
	}

	// A client that hung up is not an outage, and must not be reported as one.
	bindings, trading = newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Main", time.Now())
	trading.fail = context.DeadlineExceeded
	_, err = NewAccounts(bindings, trading).List(context.Background(), user, false)
	if !is(err, context.DeadlineExceeded) || is(err, ErrTradingDown) {
		t.Errorf("a canceled request = %v, want the cancellation unchanged", err)
	}
}

// TestRenameAnswersTheFullBody: PUT /accounts gives back what GET /accounts gives
// for the same account, so a client can update its row without a second request.
func TestRenameAnswersTheFullBody(t *testing.T) {
	user := uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	accountID := accountWith(t, user, bindings, trading, "Old name", time.Now())

	item, err := NewAccounts(bindings, trading).Rename(context.Background(), user, model.RenameAccountRequest{
		AccountID: accountID, Alias: "Renamed",
	})
	if err != nil {
		t.Fatalf("Rename: %v", err)
	}
	if item.Alias != "Renamed" {
		t.Errorf("alias = %q, want the new one", item.Alias)
	}
	if item.AccountID != accountID.String() || !item.Provisioned || derefString(item.Balance) != "1000.0000000000" {
		t.Errorf("item = %+v, want the money state read alongside the rename", item)
	}
	if derefInt(item.OpenOrders) != 2 {
		t.Errorf("open_orders = %v, want the account's own totals", item.OpenOrders)
	}
	if row := bindings.rows[accountID]; row.Alias != "Renamed" {
		t.Errorf("the binding still says %q", row.Alias)
	}
}

// TestRenameKeepsTheCaseTheUserTyped while refusing a second alias that differs
// only by case: the unique index is on lower(alias), so "MAIN" and "Main" are the
// same name to this user.
func TestRenameKeepsCaseButCollidesAcrossCase(t *testing.T) {
	user := uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	first := accountWith(t, user, bindings, trading, "Main", time.Now())
	second := accountWith(t, user, bindings, trading, "Spare", time.Now())
	accounts := NewAccounts(bindings, trading)

	item, err := accounts.Rename(context.Background(), user, model.RenameAccountRequest{AccountID: second, Alias: "My Desk"})
	mustNotErr(t, err)
	if item.Alias != "My Desk" {
		t.Errorf("alias = %q, want the typed name stored as it arrived, not lowercased", item.Alias)
	}

	_, err = accounts.Rename(context.Background(), user, model.RenameAccountRequest{AccountID: second, Alias: "main"})
	if !is(err, ErrAliasTaken) {
		t.Errorf("renaming onto another account's alias across case = %v, want ErrAliasTaken", err)
	}
	if bindings.rows[second].Alias != "My Desk" {
		t.Errorf("the refused rename changed the row to %q", bindings.rows[second].Alias)
	}

	// Renaming an account to the name it already has is not a collision with itself.
	item, err = accounts.Rename(context.Background(), user, model.RenameAccountRequest{AccountID: first, Alias: "MAIN"})
	if err != nil {
		t.Errorf("renaming an account onto its own alias = %v, want success", err)
	}
	if item.Alias != "MAIN" {
		t.Errorf("alias = %q, want the newly typed case", item.Alias)
	}
}

// TestRenameOnAnAccountTheCallerDoesNotOwn: another user's account and an account
// with no binding answer the same thing, so account ids cannot be enumerated here.
func TestRenameOnAnAccountTheCallerDoesNotOwn(t *testing.T) {
	caller, owner := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	theirs := accountWith(t, owner, bindings, trading, "Theirs", time.Now())

	accounts := NewAccounts(bindings, trading)
	for _, tc := range []struct {
		name string
		id   uuid.UUID
	}{
		{"someone else's account", theirs},
		{"an account with no binding", uuid.New()},
	} {
		_, err := accounts.Rename(context.Background(), caller, model.RenameAccountRequest{AccountID: tc.id, Alias: "Mine now"})
		if !is(err, ErrAccountNotFound) {
			t.Errorf("%s = %v, want ErrAccountNotFound", tc.name, err)
		}
		if bindings.rows[theirs].Alias != "Theirs" {
			t.Errorf("%s rewrote the row: %q", tc.name, bindings.rows[theirs].Alias)
		}
	}
	if trading.calls != 0 {
		t.Errorf("fxts_trading was read %d times for an account the caller does not own, want 0", trading.calls)
	}
}

// TestRenameOfADeletedAccount: the alias is this service's to change, and a client
// reading its history wants the name it gave the account even after deletion.
func TestRenameOfADeletedAccount(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Old", time.Now())
	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Balance: "0.0000000000", Quota: "0.0000000000", Status: "DELETED"}

	item, err := NewAccounts(bindings, trading).Rename(context.Background(), user, model.RenameAccountRequest{AccountID: accountID, Alias: "Used to be mine"})
	mustNotErr(t, err)
	if item.Alias != "Used to be mine" || item.Status != model.AccountDeleted {
		t.Errorf("item = %+v, want the new alias and status deleted", item)
	}
}

// TestRenameWhenTradingIsDown: the alias is already written, and the request still
// fails rather than answering a provisioned account with null money fields. The
// rename is idempotent, so the caller can repeat it or read GET /accounts.
func TestRenameWhenTradingIsDown(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Old", time.Now())
	trading.fail = errors.New("connection refused")

	_, err := NewAccounts(bindings, trading).Rename(context.Background(), user, model.RenameAccountRequest{AccountID: accountID, Alias: "New"})
	if !is(err, ErrTradingDown) {
		t.Errorf("Rename with the view unreachable = %v, want ErrTradingDown", err)
	}
	if bindings.rows[accountID].Alias != "New" {
		t.Errorf("the alias was not written: it says %q. The rename has to stand and the read answer 503", bindings.rows[accountID].Alias)
	}
}

// TestRenameWhenBindingsAreDown refuses before reading fxts_trading at all.
func TestRenameWhenBindingsAreDown(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Old", time.Now())
	bindings.fail = errors.New("pool: exhausted")

	_, err := NewAccounts(bindings, trading).Rename(context.Background(), user, model.RenameAccountRequest{AccountID: accountID, Alias: "New"})
	if err == nil {
		t.Fatal("Rename with its own database down succeeded, want an error")
	}
	if is(err, ErrAccountNotFound) {
		t.Errorf("a dead pool was reported as a missing account: %v", err)
	}
	if trading.calls != 0 {
		t.Error("fxts_trading was read after this service's own write failed")
	}
}

// TestRenameOfAnUnprovisionedAccount: the alias is known here and the money is not,
// so the body answers provisioned false rather than pretending to know a balance.
func TestRenameOfAnUnprovisionedAccount(t *testing.T) {
	user, accountID := uuid.New(), uuid.New()
	bindings, trading := newFakeBindings(), newFakeTrading()
	bindings.add(accountID, user, "Waiting", time.Now())

	item, err := NewAccounts(bindings, trading).Rename(context.Background(), user, model.RenameAccountRequest{AccountID: accountID, Alias: "Still waiting"})
	mustNotErr(t, err)
	if item.Provisioned || item.Balance != nil {
		t.Errorf("item = %+v, want provisioned false with no money fields", item)
	}
	if item.Alias != "Still waiting" || item.Status != model.AccountActive {
		t.Errorf("item = %+v, want the alias and an active status", item)
	}
}

func derefString(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

func derefInt(v *int64) int64 {
	if v == nil {
		return -1
	}
	return *v
}

func TestSuspendedOwnerCannotRenameAccount(t *testing.T) {
	user := uuid.New()
	b, tr := newFakeBindings(), newFakeTrading()
	id := accountWith(t, user, b, tr, "initial", time.Now())
	b.status = model.StatusSuspended
	_, err := NewAccounts(b, tr).Rename(context.Background(), user, model.RenameAccountRequest{AccountID: id, Alias: "updated"})
	if !errors.Is(err, ErrUserSuspended) || b.rows[id].Alias != "initial" {
		t.Error("suspended rename must leave alias unchanged")
	}
}

func TestAccountSummaryUsesOneTradingRead(t *testing.T) {
	user := uuid.New()
	b, tr := newFakeBindings(), newFakeTrading()
	id := accountWith(t, user, b, tr, "initial", time.Now())
	s := NewAccounts(b, tr)
	_, err := s.List(context.Background(), user, false)
	mustNotErr(t, err)
	if tr.calls != 1 {
		t.Errorf("list split the trading snapshot over %d reads", tr.calls)
	}
	tr.calls = 0
	_, err = s.Rename(context.Background(), user, model.RenameAccountRequest{AccountID: id, Alias: "updated"})
	mustNotErr(t, err)
	if tr.calls != 1 {
		t.Errorf("rename split the trading snapshot over %d reads", tr.calls)
	}
}
