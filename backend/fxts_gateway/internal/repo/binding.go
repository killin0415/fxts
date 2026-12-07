package repo

import (
	"context"
	"errors"
	"fxts_gateway/internal/model"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// accountColumns reads both ids as their own column type, for the same reason
// userColumns does.
const accountColumns = `account_id, user_id, alias, created_at, updated_at`

// Bindings is the account_bindings table: who owns which trading account, and
// what they call it. fxts_trading's rows are not here — this table only decides
// ownership, which is why it can be written without coordinating with the other
// database. See docs/adr/fxts_gateway/0002.
type Bindings struct {
	pool *pgxpool.Pool
}

func NewBindings(db *DB) *Bindings {
	return &Bindings{pool: db.Pool}
}

// Bind records that a user owns an account id. The account id is minted by
// cmd/accountctl, never here: the same uuid has to reach fxts_trading on the
// topic, so there is exactly one place allowed to choose it.
//
// A missing user is refused by the foreign key rather than by a lookup first: one
// statement, one round trip, and no window where the user disappears in between.
func (b *Bindings) Bind(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	row := b.pool.QueryRow(ctx,
		`INSERT INTO account_bindings (account_id, user_id, alias)
		 VALUES ($1, $2, $3)
		 RETURNING `+accountColumns,
		pguuid.To(accountID), pguuid.To(userID), alias)
	return b.scan(row)
}

// Rename sets the alias, but only on a row the given user owns. A row that is not
// theirs answers the same way a missing one does, so this cannot be used to probe
// which account ids exist. Renaming a deleted account is allowed: the alias is a
// label in this database and trading's status does not constrain it.
func (b *Bindings) Rename(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	tx, err := b.pool.Begin(ctx)
	if err != nil {
		return model.AccountBinding{}, err
	}
	defer tx.Rollback(ctx)
	// Check ownership and lock the user's current status through the mutation.
	var status string
	err = tx.QueryRow(ctx, `SELECT u.status FROM users u JOIN account_bindings b ON b.user_id=u.id
 WHERE b.account_id=$1 AND u.id=$2 FOR SHARE OF u`, pguuid.To(accountID), pguuid.To(userID)).Scan(&status)
	if errors.Is(err, pgx.ErrNoRows) {
		return model.AccountBinding{}, ErrNoBinding
	}
	if err != nil {
		return model.AccountBinding{}, err
	}
	if status != model.StatusActive {
		return model.AccountBinding{}, ErrUserSuspended
	}
	row := tx.QueryRow(ctx,
		`UPDATE account_bindings SET alias = $3, updated_at = now()
		 WHERE account_id = $1 AND user_id = $2
		 RETURNING `+accountColumns,
		pguuid.To(accountID), pguuid.To(userID), alias)
	binding, err := b.scan(row)
	if err != nil {
		return model.AccountBinding{}, err
	}
	return binding, tx.Commit(ctx)
}

// Get reports one binding, and whether it belongs to the given user.
func (b *Bindings) Get(ctx context.Context, accountID, userID uuid.UUID) (model.AccountBinding, error) {
	row := b.pool.QueryRow(ctx,
		`SELECT `+accountColumns+` FROM account_bindings WHERE account_id = $1 AND user_id = $2`,
		pguuid.To(accountID), pguuid.To(userID))
	return b.scan(row)
}

// ListByUser returns the user's accounts, newest first — the same order GET /orders
// uses, so a client sees the newest thing at the top of both lists.
func (b *Bindings) ListByUser(ctx context.Context, userID uuid.UUID) ([]model.AccountBinding, error) {
	rows, err := b.pool.Query(ctx,
		`SELECT `+accountColumns+` FROM account_bindings WHERE user_id = $1
		 ORDER BY created_at DESC, account_id DESC`,
		pguuid.To(userID))
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []model.AccountBinding
	for rows.Next() {
		binding, err := b.scanRow(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, binding)
	}
	return out, rows.Err()
}

// Owner answers who owns an account id, with the user's role and status joined in.
// Both come from this database's live row, not from the caller's token: a demotion
// or a suspension changes what a command says about itself immediately. That is
// what makes the source claim worth recording. See docs/adr/fxts_gateway/0004.
type AccountOwner struct {
	UserID uuid.UUID
	Alias  string
	Role   string
	Status string
}

func (b *Bindings) Owner(ctx context.Context, accountID uuid.UUID) (AccountOwner, error) {
	var (
		out    AccountOwner
		userID pgtype.UUID
	)
	// The account id is not selected: the caller asked about it, so echoing it back
	// would be a second place to read the same value from.
	err := b.pool.QueryRow(ctx,
		`SELECT b.user_id, b.alias, u.role, u.status
		 FROM account_bindings b JOIN users u ON u.id = b.user_id
		 WHERE b.account_id = $1`,
		pguuid.To(accountID)).Scan(&userID, &out.Alias, &out.Role, &out.Status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return AccountOwner{}, ErrNoBinding
		}
		return AccountOwner{}, err
	}

	out.UserID = pguuid.MustFrom(userID)
	return out, nil
}

// scan maps a lookup failure onto the named error and a unique violation onto the
// alias rule, so callers never see a Postgres constraint name.
func (b *Bindings) scan(row pgx.Row) (model.AccountBinding, error) {
	binding, err := b.scanRow(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.AccountBinding{}, ErrNoBinding
		}
		return model.AccountBinding{}, bindingErr(err)
	}
	return binding, nil
}

// rowScanner is the part of pgx.Row and pgx.Rows this file needs: both scan one
// row into destinations, which lets one scanner serve a lookup and a list.
type rowScanner interface {
	Scan(dest ...any) error
}

func (b *Bindings) scanRow(row rowScanner) (model.AccountBinding, error) {
	var (
		binding   model.AccountBinding
		accountID pgtype.UUID
		userID    pgtype.UUID
		err       error
	)
	err = row.Scan(&accountID, &userID, &binding.Alias, &binding.CreatedAt, &binding.UpdatedAt)
	if err != nil {
		return model.AccountBinding{}, err
	}
	// Both columns are NOT NULL in schema.sql — the first is the primary key and the
	// second a foreign key — so a NULL is a row that contradicts the schema.
	binding.AccountID = pguuid.MustFrom(accountID)
	binding.UserID = pguuid.MustFrom(userID)
	return binding, nil
}

// bindingErr names the three constraints this table can violate. 23505 arrives
// either from the alias expression index or from the primary key; 23503 from the
// foreign key onto users. Everything else is a database error, unchanged.
func bindingErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "23505":
			switch pgErr.ConstraintName {
			case "account_bindings_alias_lower_unique":
				return ErrAliasTaken
			case "account_bindings_pkey":
				return ErrAccountBound
			}
		case "23503":
			return ErrNoUser
		}
	}
	return err
}

// EnsureBinding is the bootstrap-only get-or-create. The expression index decides
// identity just as it does for ordinary Bind. A conflict must RETURN the winning
// row even if it only committed while this statement was waiting; a SELECT in
// the same statement as ON CONFLICT DO NOTHING could miss it at READ COMMITTED.
// Preserve the existing alias spelling, ID and timestamps.
func (b *Bindings) EnsureBinding(ctx context.Context, accountID, userID uuid.UUID, alias string) (model.AccountBinding, error) {
	row := b.pool.QueryRow(ctx,
		`INSERT INTO account_bindings (account_id, user_id, alias)
         VALUES ($1, $2, $3)
         ON CONFLICT (user_id, lower(alias)) DO UPDATE SET alias = account_bindings.alias
         RETURNING `+accountColumns,
		pguuid.To(accountID), pguuid.To(userID), alias)
	return b.scan(row)
}
