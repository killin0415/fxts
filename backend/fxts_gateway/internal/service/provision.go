package service

import (
	"context"
	"fmt"
	"fxts_gateway/internal/model"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

type provisionBindings interface {
	Bind(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error)
	EnsureBinding(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error)
}

// Provisioner creates trading accounts. It is not an HTTP endpoint: an account id
// has to reach fxts_trading on a topic before it means anything there, so the
// decision of what an account is called and what it starts with belongs to the
// operator who runs cmd/accountctl, not to a caller with a token. See docs/adr/fxts_gateway/0001.
type Provisioner struct {
	bindings provisionBindings
	trading  tradingReader
	commands *commandPublisher
	topic    string
}

func NewProvisioner(bindings provisionBindings, trading tradingReader, pub publisher, topic string) (*Provisioner, error) {
	if topic == "" {
		return nil, fmt.Errorf("service: an account topic is required")
	}
	if pub == nil {
		return nil, fmt.Errorf("service: a publisher is required")
	}
	return &Provisioner{
		bindings: bindings,
		trading:  trading,
		commands: newCommandPublisher(pub),
		topic:    topic,
	}, nil
}

// Provision mints an account id, records who owns it, and publishes the command
// that makes it exist in fxts_trading.
//
// The alias and the seed arrive checked, by cmd/accountctl through
// internal/handler.ValidateAlias and ValidateBalance: an operator who typed either
// wrongly is told so at the terminal rather than learning it from a command nobody
// can see.
//
// The binding is written first on purpose. If the publish fails afterwards the
// binding stands and is reported: an account the gateway knows about but trading
// has no row for shows as unprovisioned in GET /accounts, which is the truth a
// maintainer can act on. Removing the binding instead would delete the only record
// of what needs republishing, and the id is not something a user can see anyway.
func (p *Provisioner) Provision(ctx context.Context, userID uuid.UUID, alias string, balance wire.Amount) (model.AccountBinding, error) {
	// Minted here because the same uuid has to be this service's primary key and
	// fxts_trading's: there is exactly one place allowed to choose it.
	accountID := uuid.NewV7()

	binding, err := p.bindings.Bind(ctx, accountID, userID, alias)
	if err != nil {
		return model.AccountBinding{}, storeErr(err)
	}

	return p.publishBinding(ctx, binding, balance)
}

// Ensure reuses this user's binding for the case-insensitive alias. A command
// can still be in flight when checked; trading's CREATE_ACCOUNT is idempotent
// by account ID. A retry must request the original seed.
func (p *Provisioner) Ensure(ctx context.Context, userID uuid.UUID, alias string, balance wire.Amount) (model.AccountBinding, error) {
	binding, err := p.bindings.EnsureBinding(ctx, uuid.NewV7(), userID, alias)
	if err != nil {
		return model.AccountBinding{}, storeErr(err)
	}
	exists, err := p.IsProvisioned(ctx, binding.AccountID)
	if err != nil || exists {
		return binding, err
	}
	return p.publishBinding(ctx, binding, balance)
}

func (p *Provisioner) publishBinding(ctx context.Context, binding model.AccountBinding, balance wire.Amount) (model.AccountBinding, error) {
	accountID, userID := binding.AccountID, binding.UserID
	err := p.commands.publish(ctx, p.topic, command{
		Type:      wire.CreateAccount,
		Source:    wire.SourceAccountCtl,
		UserID:    userID,
		AccountID: accountID,
		Payload: wire.CreateAccountPayload{
			UserID:    userID,
			AccountID: accountID,
			Balance:   balance,
		},
	})
	if err != nil {
		return binding, fmt.Errorf("%w: the account is bound to this user but was not published; it will read as unprovisioned until the command is sent again (account_id=%s)", err, accountID)
	}
	return binding, nil
}

// IsProvisioned reports whether fxts_trading has created the account yet. The
// command travels through a topic, so this is true only after that side consumed
// it — which is why cmd/accountctl waits rather than assuming.
func (p *Provisioner) IsProvisioned(ctx context.Context, accountID uuid.UUID) (bool, error) {
	states, err := p.trading.AccountStates(ctx, []uuid.UUID{accountID})
	if err != nil {
		return false, tradingErr(err)
	}
	_, ok := states[accountID]
	return ok, nil
}
