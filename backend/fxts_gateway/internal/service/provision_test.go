package service

import (
	"context"
	"errors"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
	"strings"
	"testing"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// mustSeed is the seed cmd/accountctl hands over after handler.ValidateBalance has
// checked it: the service receives the contract's money, not the operator's text.
func mustSeed(t *testing.T, text string) wire.Amount {
	t.Helper()
	amount, err := wire.AmountOf(text)
	if err != nil {
		t.Fatalf("seed %q: %v", text, err)
	}
	return amount
}

func newProvisioner() (*Provisioner, *fakeBindings, *fakeTrading, *fakePublisher) {
	bindings, trading, pub := newFakeBindings(), newFakeTrading(), &fakePublisher{}
	provisioner, err := NewProvisioner(bindings, trading, pub, "fx.accounts")
	if err != nil {
		panic("NewProvisioner: " + err.Error())
	}
	return provisioner, bindings, trading, pub
}

// TestProvisionRecordsThenPublishes: the binding is written first and the command
// carries the same freshly minted account id, so the two databases agree on an id
// nobody else is allowed to choose. See docs/adr/fxts_gateway/0001.
func TestProvisionRecordsThenPublishes(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, _, pub := newProvisioner()

	binding, err := provisioner.Provision(context.Background(), userID, "Main", mustSeed(t, "1000.0000000000"))
	if err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if binding.AccountID == uuid.Nil() || !isUUIDv7(binding.AccountID) {
		t.Errorf("account_id = %v, want a fresh UUIDv7 so ids sort with time", binding.AccountID)
	}
	if binding.UserID != userID || binding.Alias != "Main" {
		t.Errorf("binding = %+v, want the operator's user and alias", binding)
	}
	if bindings.rows[binding.AccountID].AccountID != binding.AccountID {
		t.Error("the binding was not recorded")
	}

	msg := pub.one(t)
	if msg.topic != "fx.accounts" {
		t.Errorf("topic = %q, want fx.accounts", msg.topic)
	}
	if msg.env.CommandType != wire.CreateAccount {
		t.Errorf("command_type = %q, want %s", msg.env.CommandType, wire.CreateAccount)
	}
	// cmd/accountctl is not a user, and its commands must not look like one's:
	// fxts_trading records who made the account, and "an operator" is the truth.
	if msg.env.Source != wire.SourceAccountCtl {
		t.Errorf("source = %q, want %s", msg.env.Source, wire.SourceAccountCtl)
	}
	if string(msg.msg.Key) != binding.AccountID.String() {
		t.Errorf("key = %q, want the account id so one account's commands stay ordered", string(msg.msg.Key))
	}

	var payload wire.CreateAccountPayload
	msg.payload(t, &payload)
	if payload.UserID != userID || payload.AccountID != binding.AccountID {
		t.Errorf("payload ids = %+v, want user %v account %v", payload, userID, binding.AccountID)
	}
	if wire.Text(payload.Balance.Money) != "1000.0000000000" {
		t.Errorf("balance = %s, want the seed as the contract's money", wire.Text(payload.Balance.Money))
	}
}

// TestProvisionKeepsTheBindingWhenThePublishFails: the account the gateway knows
// about and trading does not is the record of what needs republishing. Rolling the
// binding back would destroy the only evidence, and the id is not something a user
// can see anyway.
func TestProvisionKeepsTheBindingWhenThePublishFails(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, trading, pub := newProvisioner()
	pub.fail = errors.New("broker: topic fx.accounts is unavailable")

	binding, err := provisioner.Provision(context.Background(), userID, "Half made", mustSeed(t, "1000"))
	if !is(err, ErrPublishFailed) {
		t.Fatalf("Provision with a dead broker = %v, want ErrPublishFailed", err)
	}
	if binding.AccountID == uuid.Nil() {
		t.Fatal("no binding was returned, so the operator cannot be told which account to republish")
	}
	if !strings.Contains(err.Error(), binding.AccountID.String()) {
		t.Errorf("error %q does not name the account_id that has to be republished", err)
	}
	if _, ok := bindings.rows[binding.AccountID]; !ok {
		t.Error("the binding was rolled back, which loses the only record of the half-made account")
	}

	// It reads as unprovisioned rather than as missing: that is the truth a
	// maintainer can act on.
	list, err := NewAccounts(bindings, trading).List(context.Background(), userID, false)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].Provisioned || list.Items[0].Balance != nil {
		t.Errorf("the half-made account reads as %+v, want one unprovisioned account", list.Items)
	}
	if provisioned, err := provisioner.IsProvisioned(context.Background(), binding.AccountID); err != nil || provisioned {
		t.Errorf("IsProvisioned = %v %v, want false: trading has no row yet", provisioned, err)
	}
}

// TestProvisionStoresTheAliasAsTyped: what cmd/accountctl handed over is what the
// binding carries. Trimming and length are the edge's answer
// (internal/handler.ValidateAlias, which accountctl calls before provisioning), and
// uniqueness is compared case-folded by the index, so the stored name stays as the
// operator wrote it.
func TestProvisionStoresTheAliasAsTyped(t *testing.T) {
	userID := uuid.New()
	provisioner, bindings, _, pub := newProvisioner()

	binding, err := provisioner.Provision(context.Background(), userID, "My Desk", mustSeed(t, "1000"))
	mustNotErr(t, err)
	if binding.Alias != "My Desk" {
		t.Errorf("alias = %q, want it stored as given", binding.Alias)
	}
	if bindings.rows[binding.AccountID].Alias != "My Desk" {
		t.Errorf("the stored alias is %q", bindings.rows[binding.AccountID].Alias)
	}

	var payload wire.CreateAccountPayload
	pub.one(t).payload(t, &payload)
	if payload.AccountID != binding.AccountID {
		t.Error("the published account id is not the bound one")
	}
}

// TestProvisionRefusesADuplicateAliasForTheSameUser before publishing: fxts_trading
// would have created an account the gateway then refuses to name, and a collision
// discovered after the publish is a half-made account.
func TestProvisionRefusesADuplicateAliasForTheSameUser(t *testing.T) {
	userID := uuid.New()
	provisioner, _, _, pub := newProvisioner()

	if _, err := provisioner.Provision(context.Background(), userID, "Main", mustSeed(t, "1000")); err != nil {
		t.Fatalf("first Provision: %v", err)
	}
	_, err := provisioner.Provision(context.Background(), userID, "MAIN", mustSeed(t, "1000"))
	if !is(err, ErrAliasTaken) {
		t.Errorf("second Provision with the same name across case = %v, want ErrAliasTaken", err)
	}
	if len(pub.sent) != 1 {
		t.Errorf("%d commands published, want the colliding one never to reach the topic", len(pub.sent))
	}

	// Another user may have an account of the same name: uniqueness is per user.
	other := uuid.New()
	if _, err := provisioner.Provision(context.Background(), other, "Main", mustSeed(t, "1000")); err != nil {
		t.Errorf("another user's Provision with the same alias = %v, want success", err)
	}
}

// TestProvisionRefusesAnUnknownUser: the binding's user_id is a foreign key, so a
// user that does not exist is refused by the database rather than recorded.
func TestProvisionRefusesAnUnknownUser(t *testing.T) {
	provisioner, _, _, pub := newProvisioner()
	bindings := &fakeBindings{rows: map[uuid.UUID]model.AccountBinding{}, fail: repo.ErrNoUser}

	provisioner.bindings = bindings
	_, err := provisioner.Provision(context.Background(), uuid.New(), "Main", mustSeed(t, "1000"))
	if err == nil {
		t.Fatal("Provision for a user with no row succeeded, want an error")
	}
	if !is(err, ErrUserNotFound) {
		t.Errorf("a missing user = %v, want ErrUserNotFound: the binding's user_id is a foreign key", err)
	}
	if len(pub.sent) != 0 {
		t.Error("an account for a nonexistent user was published")
	}
}

// TestIsProvisioned is what cmd/accountctl waits on: the command travels through a
// topic, so the account exists in fxts_trading only once that side consumed it.
func TestIsProvisioned(t *testing.T) {
	accountID := uuid.New()
	provisioner, _, trading, _ := newProvisioner()

	trading.accounts[accountID] = repo.TradingAccount{AccountID: accountID, Status: "ACTIVE"}
	provisioned, err := provisioner.IsProvisioned(context.Background(), accountID)
	if err != nil || !provisioned {
		t.Errorf("IsProvisioned = %v %v, want true once trading has the row", provisioned, err)
	}

	provisioned, err = provisioner.IsProvisioned(context.Background(), uuid.New())
	if err != nil || provisioned {
		t.Errorf("IsProvisioned for an unknown id = %v %v, want false and no error", provisioned, err)
	}

	trading.fail = errors.New("connection refused")
	if _, err := provisioner.IsProvisioned(context.Background(), accountID); !is(err, ErrTradingDown) {
		t.Errorf("IsProvisioned with the view unreachable = %v, want ErrTradingDown", err)
	}
}

// TestProvisionOnlyReadsTheViewItNeeds: provisioning never reads the order views,
// so cmd/accountctl can run against a deployment whose read-only role has only
// been granted what the script needs.
func TestProvisionOnlyReadsTheViewItNeeds(t *testing.T) {
	provisioner, _, trading, _ := newProvisioner()

	if _, err := provisioner.Provision(context.Background(), uuid.New(), "Main", mustSeed(t, "1000")); err != nil {
		t.Fatalf("Provision: %v", err)
	}
	if trading.calls != 0 {
		t.Errorf("Provision read fxts_trading %d times, want 0: the account appears only after IsProvisioned", trading.calls)
	}
}

func TestNewProvisionerRequiresItsSeams(t *testing.T) {
	bindings, trading := newFakeBindings(), newFakeTrading()

	if _, err := NewProvisioner(bindings, trading, &fakePublisher{}, ""); err == nil {
		t.Error("NewProvisioner with no topic accepted, want an error: an account nobody can be told about is worse than no account")
	}
	if _, err := NewProvisioner(bindings, trading, nil, "fx.accounts"); err == nil {
		t.Error("NewProvisioner with no publisher accepted, want an error")
	}
}

func TestEnsureRecoversOriginalBindingAndNeverReseeds(t *testing.T) {
	ctx := context.Background()
	p, bindings, trading, pub := newProvisioner()
	owner := uuid.New()
	seed := mustSeed(t, "125")
	pub.fail = errors.New("offline")
	pending, err := p.Ensure(ctx, owner, "Main", seed)
	if !errors.Is(err, ErrPublishFailed) || pending.AccountID == uuid.Nil() {
		t.Fatalf("initial publish failure: %v, %+v", err, pending)
	}
	pub.fail = nil
	recovered, err := p.Ensure(ctx, owner, "MAIN", seed)
	mustNotErr(t, err)
	if pending != recovered || len(bindings.rows) != 1 {
		t.Fatal("recovery replaced the original binding")
	}
	var command wire.CreateAccountPayload
	pub.one(t).payload(t, &command)
	if command.AccountID != pending.AccountID || command.UserID != owner || wire.Text(command.Balance.Money) != "125.0000000000" {
		t.Fatalf("unexpected recovery command: %+v", command)
	}
	trading.accounts[recovered.AccountID] = repo.TradingAccount{AccountID: recovered.AccountID, Status: "ACTIVE", Balance: "72.0000000000"}
	again, err := p.Ensure(ctx, owner, "main", mustSeed(t, "250"))
	mustNotErr(t, err)
	if again != recovered || len(pub.sent) != 1 {
		t.Error("funded binding must be returned without publishing")
	}
	other, err := p.Ensure(ctx, uuid.New(), "main", seed)
	mustNotErr(t, err)
	if other.AccountID == again.AccountID || len(bindings.rows) != 2 || len(pub.sent) != 2 {
		t.Fatal("another user's alias was reused")
	}
}
