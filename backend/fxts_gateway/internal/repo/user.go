package repo

import (
	"context"
	"errors"
	"fmt"
	"fxts_gateway/internal/model"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// userColumns reads id as its own column type: fxts_common/pguuid is what turns it
// into a uuid.UUID, so this package renders no id as text.
const userColumns = `id, username, email, password_hash, role, status, created_at, updated_at`

// Users is the users table.
type Users struct {
	pool *pgxpool.Pool
}

func NewUsers(db *DB) *Users {
	return &Users{pool: db.Pool}
}

// Create inserts an account with the given role; status always starts active.
func (u *Users) Create(ctx context.Context, id uuid.UUID, username, email, passwordHash, role string) (model.User, error) {
	row := u.pool.QueryRow(ctx,
		`INSERT INTO users (id, username, email, password_hash, role)
		 VALUES ($1, $2, $3, $4, $5)
		 RETURNING `+userColumns,
		pguuid.To(id), username, email, passwordHash, role)
	return u.scan(row)
}

func (u *Users) GetByID(ctx context.Context, id uuid.UUID) (model.User, error) {
	row := u.pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE id = $1`, pguuid.To(id))
	return u.scan(row)
}

// GetByUsername looks up the stored lowercase username.
func (u *Users) GetByUsername(ctx context.Context, username string) (model.User, error) {
	row := u.pool.QueryRow(ctx, `SELECT `+userColumns+` FROM users WHERE username = $1`, username)
	return u.scan(row)
}

// UpdateProfile applies only the supplied fields to the current row.
func (u *Users) UpdateProfile(ctx context.Context, id uuid.UUID, username, email *string) (model.User, error) {
	row := u.pool.QueryRow(ctx,
		`UPDATE users SET username = coalesce($2,username), email = coalesce($3,email), updated_at = now()
		 WHERE id = $1 AND status = 'active'
		 RETURNING `+userColumns,
		pguuid.To(id), username, email)
	user, err := u.scan(row)
	if errors.Is(err, ErrNoUser) {
		// A concurrent suspension must refuse the write, not masquerade as a
		// missing account. Only the failed conditional update needs this read.
		if _, lookupErr := u.GetByID(ctx, id); lookupErr != nil {
			return model.User{}, lookupErr
		}
		return model.User{}, ErrUserSuspended
	}
	return user, err
}

// ChangePasswordAndRevoke serializes with login's verified-user lock. The token
// deletion is a second statement so a login that just committed is visible.
func (u *Users) ChangePasswordAndRevoke(ctx context.Context, id uuid.UUID, expectedHash, newHash string) error {
	tx, err := u.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var hash, status string
	key := pguuid.To(id)
	err = tx.QueryRow(ctx, `SELECT password_hash,status FROM users WHERE id=$1 FOR UPDATE`, key).Scan(&hash, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNoUser
	}
	if err != nil {
		return err
	}
	if status != model.StatusActive {
		return ErrUserSuspended
	}
	if hash != expectedHash {
		return ErrCredentialChanged
	}
	if _, err = tx.Exec(ctx, `UPDATE users SET password_hash=$2,updated_at=now() WHERE id=$1`, key, newHash); err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `DELETE FROM refresh_tokens WHERE user_id=$1`, key); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// Delete removes the row; refresh_tokens cascades with it. account_bindings does
// not: its foreign key is RESTRICT, so a user who still owns accounts is refused
// rather than unbound. Money state lives in fxts_trading's database, and a cascade
// here would leave that row owned by nobody with no way to find it again.
func (u *Users) Delete(ctx context.Context, id uuid.UUID) error {
	tag, err := u.pool.Exec(ctx, `DELETE FROM users WHERE id = $1`, pguuid.To(id))
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23503" {
			return ErrUserHasAccounts
		}
		return err
	}
	if tag.RowsAffected() == 0 {
		return ErrNoUser
	}
	return nil
}

// CountAdmins reports how many admin accounts exist, for the startup seed.
func (u *Users) CountAdmins(ctx context.Context) (int, error) {
	var n int
	err := u.pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE role = 'admin'`).Scan(&n)
	if err != nil {
		return 0, fmt.Errorf("repo: cannot count admins: %w", err)
	}
	return n, nil
}

func (u *Users) scan(row pgx.Row) (model.User, error) {
	var (
		user model.User
		id   pgtype.UUID
		err  error
	)
	err = row.Scan(&id, &user.Username, &user.Email, &user.PasswordHash, &user.Role, &user.Status, &user.CreatedAt, &user.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return model.User{}, ErrNoUser
		}
		return model.User{}, duplicateErr(err)
	}

	// users.id is the primary key, so a NULL here is a row that contradicts
	// schema.sql rather than a user with no id.
	user.ID = pguuid.MustFrom(id)
	return user, nil
}

// duplicateErr maps a unique-violation to the named error so callers never
// have to know Postgres constraint names.
func duplicateErr(err error) error {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		switch pgErr.ConstraintName {
		case "users_username_unique":
			return ErrDuplicateUsername
		case "users_email_lower_unique":
			return ErrDuplicateEmail
		}
	}
	return err
}
