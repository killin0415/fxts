package service

import (
	"context"
	"errors"
	"fmt"
	"fxts_gateway/internal/model"
	"fxts_gateway/internal/repo"
	"strings"
	"uuid"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// zeroMargin is the contract's zero at the contract's scale. An account with
// nothing open reports it: trading's aggregate has no row for such an account, and
// the empty string a missing map entry would render is not a money value at all
// (`docs/adr/fxts_gateway/0017`).
var zeroMargin = wire.Text(wire.Zero)

// fxts_trading's account statuses, spelled as its table stores them.
const (
	tradingAccountActive  = "ACTIVE"
	tradingAccountDeleted = "DELETED"
)

// Accounts is what a caller can see about their own trading accounts, and the
// alias they can give them. Money state is never decided here: it is read from
// fxts_trading's view, and this service only decides which accounts a caller may
// read at all.
type Accounts struct {
	bindings bindingStore
	trading  tradingReader
}

func NewAccounts(bindings bindingStore, trading tradingReader) *Accounts {
	return &Accounts{bindings: bindings, trading: trading}
}

// OwnedIDs reports the account ids the caller owns, as they appear on the wire:
// canonical lowercase uuids. Unlike List it reads only this service's bindings, so
// it costs one query and never touches fxts_trading's database — which is what a
// websocket upgrade can afford before it answers 101. Deleted accounts are
// included: an account that was torn down can still be closing an order, and not
// streaming that would hide the one event a caller most wants.
//
// A user with no bindings gets an empty list, not an error: GET /ws/trades for
// such a user is a stream that says nothing, which is the truth.
func (s *Accounts) OwnedIDs(ctx context.Context, userID uuid.UUID) ([]string, error) {
	bindings, err := s.bindings.ListByUser(ctx, userID)
	if err != nil {
		return nil, storeErr(err)
	}
	ids := make([]string, len(bindings))
	for i, b := range bindings {
		ids[i] = b.AccountID.String()
	}
	return ids, nil
}

// List reports every account the caller owns, newest first.
//
// Deleted accounts are left out unless includeDeleted is set: a deleted account is
// still something a client wants to find when it is paging through order history,
// which is why GET /orders covers it unconditionally. An account bound here but not
// yet created there is listed: it is not deleted, and hiding it would make the
// provisioning step look like it lost the account.
func (s *Accounts) List(ctx context.Context, userID uuid.UUID, includeDeleted bool) (model.AccountList, error) {
	bindings, err := s.bindings.ListByUser(ctx, userID)
	if err != nil {
		return model.AccountList{}, storeErr(err)
	}

	ids := make([]uuid.UUID, len(bindings))
	for i, b := range bindings {
		ids[i] = b.AccountID
	}
	if len(ids) == 0 {
		// Nothing to ask fxts_trading about: a user who has never been given an
		// account has an empty list, not a failure. The same rule GET /orders uses.
		return model.AccountList{Items: []model.AccountResponse{}}, nil
	}

	states, err := s.trading.AccountStates(ctx, ids)
	if err != nil {
		return model.AccountList{}, tradingErr(err)
	}
	items := make([]model.AccountResponse, 0, len(bindings))
	for _, b := range bindings {
		state, provisioned := states[b.AccountID]
		if !includeDeleted && provisioned && state.Status == tradingAccountDeleted {
			continue
		}
		items = append(items, renderAccount(b, state, provisioned))
	}
	return model.AccountList{Items: items}, nil
}

// Rename changes an account's alias and answers with the same body GET /accounts
// gives for it.
//
// The alias is written first, then read back together with the money state. If
// fxts_trading is unreachable the rename has happened and the request answers 503:
// an alias change is idempotent, so the caller can repeat it and get the body, or
// read GET /accounts. Answering 200 with null money fields instead would report a
// provisioned account as if it were not.
//
// The alias arrives trimmed and checked, and the account id present, because the
// endpoint refused otherwise (see internal/handler/validate.go). What only this
// service decides is that the account belongs to the caller, and that no other
// account of theirs already answers to the name.
func (s *Accounts) Rename(ctx context.Context, userID uuid.UUID, req model.RenameAccountRequest) (model.AccountResponse, error) {
	binding, err := s.bindings.Rename(ctx, req.AccountID, userID, req.Alias)
	if err != nil {
		return model.AccountResponse{}, storeErr(err)
	}

	state, err := s.trading.AccountStates(ctx, []uuid.UUID{req.AccountID})
	if err != nil {
		return model.AccountResponse{}, tradingErr(err)
	}
	stateRow, provisioned := state[req.AccountID]
	return renderAccount(binding, stateRow, provisioned), nil
}

// renderAccount joins the two halves of an account. Everything the caller owns
// comes from the binding; everything about the money comes from the view, and is
// absent rather than zero when the view has no row — zero would be a balance. The
// open-position aggregate is the exception, because it has no row to be absent
// over: nothing open is a margin of zero, and that is what a caller is told
// (`docs/adr/fxts_gateway/0017`).
func renderAccount(binding model.AccountBinding, state repo.TradingAccount, provisioned bool) model.AccountResponse {
	out := model.AccountResponse{
		AccountID:   binding.AccountID.String(),
		Alias:       binding.Alias,
		Status:      model.AccountActive,
		Provisioned: provisioned,
		CreatedAt:   binding.CreatedAt,
	}
	if !provisioned {
		return out
	}

	status := strings.ToLower(state.Status)
	out.Status = status
	out.Balance = &state.Balance
	out.Quota = &state.Quota
	margin := state.UsedMargin
	if margin == "" {
		margin = zeroMargin
	}
	out.UsedMargin = &margin
	out.OpenOrders = &state.OpenOrders
	return out
}

// tradingErr turns a read failure against fxts_trading into the one service error
// for it. A canceled request is not an outage: it stays what it is, so the handler
// does not blame another service for a client that hung up.
func tradingErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrTradingDown, err)
}
