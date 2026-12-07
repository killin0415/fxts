package repo

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"fxts_trading/internal/model"
	"github.com/kurotail/fxts/backend/fxts_common/pguuid"
	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Serialize by command ID before checking the receipt: a colliding delivery
// can name a different account, so locking the account alone is insufficient.
// Hash collisions only serialize unrelated commands; identity uses the full UUID.
func (d *DB) applyMovement(ctx context.Context, tx pgx.Tx, it model.Item, now int64) (model.Outcome, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))`, it.Command.CommandID.String()); err != nil {
		return model.Outcome{}, err
	}
	id, account, user := pguuid.To(it.Command.CommandID), pguuid.To(it.Account), pguuid.To(it.UserID)
	at := int64(it.Command.Timestamp)
	delta := toNumeric(it.Delta)
	var balance, quota pgtype.Numeric
	var same bool
	err := tx.QueryRow(ctx, `SELECT account_id = $2 AND user_id = $3 AND source = $4 AND command_at = $5 AND delta = $6,
        balance_after, quota_after FROM balance_movements WHERE command_id = $1`,
		id, account, user, it.Command.Source, at, delta).Scan(&same, &balance, &quota)
	switch {
	case err == nil:
		if !same {
			return rejected(it, wire.Rejectf(wire.CodeValidation, "balance command %s already used with different inputs", it.Command.CommandID)), nil
		}
	case errors.Is(err, pgx.ErrNoRows):
		// Either both changes commit, or neither does. The receipt captures
		// this UPDATE's absolute results even if the account moves again.
		err = tx.QueryRow(ctx, `WITH moved AS (
            UPDATE accounts SET balance = balance + $6, quota = quota + $6, updated_at = $7
              WHERE account_id = $2 AND status = 'ACTIVE' RETURNING balance, quota
        ) INSERT INTO balance_movements (command_id, account_id, user_id, source, command_at, delta, balance_after, quota_after)
          SELECT $1, $2, $3, $4, $5, $6, balance, quota FROM moved
          RETURNING balance_after, quota_after`, id, account, user, it.Command.Source, at, delta, now).Scan(&balance, &quota)
		if errors.Is(err, pgx.ErrNoRows) {
			return d.diagnoseMissing(ctx, tx, it)
		}
	}
	if err != nil {
		return model.Outcome{}, err
	}
	post, err := moneyPairFrom(balance, quota)
	if err != nil {
		return model.Outcome{}, err
	}
	return model.OK(it, accountData(it.Account, post, it, false)), nil
}
