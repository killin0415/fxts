package repo

import (
	"context"
	"errors"
	"fmt"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
)

// Tokens is the refresh_tokens table: at most one active row per user.
type Tokens struct {
	pool *pgxpool.Pool
}

func NewTokens(db *DB) *Tokens {
	return &Tokens{pool: db.Pool}
}

// Store makes jti the user's only active refresh token, replacing whatever was
// there before. This is what "a new login evicts the old session" means.
func (t *Tokens) Store(ctx context.Context, jti string, userID uuid.UUID, expiresAt time.Time, verifiedHash string) error {
	// This lock orders issuance relative to a simultaneous password change. A
	// previously verified login cannot re-create a session after revocation.
	tag, err := t.pool.Exec(ctx,
		`INSERT INTO refresh_tokens (jti, user_id, expires_at)
		 SELECT $1,id,$3 FROM (
             SELECT id FROM users WHERE id=$2 AND password_hash=$4 AND status='active' FOR SHARE
         ) verified
		 ON CONFLICT (user_id) DO UPDATE
		     SET jti = EXCLUDED.jti, expires_at = EXCLUDED.expires_at, created_at = now()`,
		jti, pguuid.To(userID), expiresAt, verifiedHash)
	if err != nil {
		return fmt.Errorf("repo: cannot store refresh token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrCredentialChanged
	}
	return nil
}

// Rotate swaps the presented jti for nextJTI in one statement, so only one of
// two concurrent refreshes can win. ok is false when the presented jti is not
// the user's current token — a replay, not a server fault.
func (t *Tokens) Rotate(ctx context.Context, presentedJTI, nextJTI string, userID uuid.UUID, expiresAt time.Time) (bool, error) {
	var one int
	err := t.pool.QueryRow(ctx,
		`UPDATE refresh_tokens SET jti=$3,expires_at=$4,created_at=now()
          WHERE jti=$1 AND user_id=$2
          RETURNING 1`,
		presentedJTI, pguuid.To(userID), nextJTI, expiresAt).Scan(&one)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("repo: cannot rotate refresh token: %w", err)
	}
	return true, nil
}

// DeleteByJTI drops one token. Finding nothing is not an error: logout is
// idempotent.
func (t *Tokens) DeleteByJTI(ctx context.Context, jti string) error {
	_, err := t.pool.Exec(ctx, `DELETE FROM refresh_tokens WHERE jti = $1`, jti)
	if err != nil {
		return fmt.Errorf("repo: cannot delete refresh token: %w", err)
	}
	return nil
}

// DeleteByUser drops the user's current session. Password changes perform the
// same deletion inside their own transaction; deletion of the user cascades.
func (t *Tokens) DeleteByUser(ctx context.Context, userID uuid.UUID) error {
	_, err := t.pool.Exec(ctx, `DELETE FROM refresh_tokens WHERE user_id = $1`, pguuid.To(userID))
	if err != nil {
		return fmt.Errorf("repo: cannot revoke refresh tokens: %w", err)
	}
	return nil
}

// PurgeExpired deletes tokens whose expires_at is earlier than cutoff, at most
// limit rows per call, and reports how many went. The cutoff comes from the
// caller because expires_at is written by this process's own clock: comparing
// it against Postgres's now() would put two clocks on the same value. Postgres
// has no DELETE ... LIMIT, so the rows to drop are chosen by an id subquery.
func (t *Tokens) PurgeExpired(ctx context.Context, cutoff time.Time, limit int) (int, error) {
	tag, err := t.pool.Exec(ctx,
		`DELETE FROM refresh_tokens
		 WHERE jti IN (
		     SELECT jti FROM refresh_tokens WHERE expires_at < $1 LIMIT $2
		 )`,
		cutoff, limit)
	if err != nil {
		return 0, fmt.Errorf("repo: cannot purge expired refresh tokens: %w", err)
	}
	return int(tag.RowsAffected()), nil
}
