package service

import (
	"errors"
	"fmt"

	"fxts_gateway/internal/repo"
)

// Sentinel errors the HTTP layer maps to a status and a stable code.
var (
	ErrInvalidCredentials   = errors.New("invalid credentials")
	ErrUserSuspended        = errors.New("user suspended")
	ErrUserNotFound         = errors.New("user not found")
	ErrDuplicateUsername    = errors.New("username already taken")
	ErrDuplicateEmail       = errors.New("email already taken")
	ErrMissingAuthorization = errors.New("missing bearer token")
	ErrTokenInvalid         = errors.New("token invalid")
	ErrTokenExpired         = errors.New("token expired")
	ErrRefreshTokenInvalid  = errors.New("refresh token invalid")
	ErrScopeMissing         = errors.New("token lacks the scope this endpoint needs")

	// ErrAccountNotFound is the answer for an account id this service has no
	// binding for. It is deliberately the same answer for "not yours" and "does
	// not exist": a caller cannot enumerate account ids through this endpoint.
	ErrAccountNotFound = errors.New("account not found")

	// ErrOrderNotFound is the answer for an order id that is not one of the
	// caller's accounts' orders — including an order that exists and belongs to
	// somebody else.
	ErrOrderNotFound = errors.New("order not found")

	// ErrCursorInvalid is a page cursor that is not one this service handed out. It
	// is the only field-shaped refusal left in this package: the cursor is this
	// service's own opaque token, so reading it back is not a rule a client can
	// break in the way a username or an amount is (see internal/handler/validate.go
	// for those). The handler answers it as a validation failure all the same.
	ErrCursorInvalid = errors.New("cursor is not a valid cursor")

	ErrAliasTaken    = errors.New("alias already taken for this user")
	ErrAccountsExist = errors.New("this user still has accounts")
	ErrAccountBound  = errors.New("account is already bound")
	ErrTradingDown   = errors.New("the trading database is not reachable")
	ErrPublishFailed = errors.New("the command could not be published")

	// ErrRoleUnknown is a bug, not a client mistake: the users table's CHECK
	// constraint only stores 'user' and 'admin'.
	ErrRoleUnknown = errors.New("role has no scope set")
)

// storeErr translates persistence errors into service-level ones, so the HTTP
// layer never sees a Postgres concept.
func storeErr(err error) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, repo.ErrCredentialChanged):
		return fmt.Errorf("%w: %w", ErrInvalidCredentials, err)
	case errors.Is(err, repo.ErrUserSuspended):
		return fmt.Errorf("%w: %w", ErrUserSuspended, err)
	case errors.Is(err, repo.ErrNoUser):
		return fmt.Errorf("%w: %w", ErrUserNotFound, err)
	case errors.Is(err, repo.ErrDuplicateUsername):
		return fmt.Errorf("%w: %w", ErrDuplicateUsername, err)
	case errors.Is(err, repo.ErrDuplicateEmail):
		return fmt.Errorf("%w: %w", ErrDuplicateEmail, err)
	case errors.Is(err, repo.ErrAliasTaken):
		return fmt.Errorf("%w: %w", ErrAliasTaken, err)
	case errors.Is(err, repo.ErrAccountBound):
		return fmt.Errorf("%w: %w", ErrAccountBound, err)
	case errors.Is(err, repo.ErrNoBinding):
		return fmt.Errorf("%w: %w", ErrAccountNotFound, err)
	case errors.Is(err, repo.ErrNoOrder):
		return fmt.Errorf("%w: %w", ErrOrderNotFound, err)
	case errors.Is(err, repo.ErrUserHasAccounts):
		return fmt.Errorf("%w: %w", ErrAccountsExist, err)
	default:
		return err
	}
}
