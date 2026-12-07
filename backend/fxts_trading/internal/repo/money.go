package repo

import (
	"math/big"

	"fxts_trading/internal/model"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/shopspring/decimal"

	"github.com/kurotail/fxts/backend/fxts_common/wire"
)

// Postgres' numeric(38,10) is where this service's money is stored, and these two
// functions are the only way a value crosses that boundary. They live here rather
// than in the shared module's contract because the column is this service's schema:
// the wire says a money value is an exact decimal text (docs/adr/fxts_common/0005),
// and only the repository has to turn that decimal into numeric's coefficient and
// exponent.

// toNumeric encodes a decimal as a Postgres numeric parameter. numeric stores
// value = Int × 10^Exp, which is exactly shopspring's coefficient and exponent, so
// no rounding happens on the way in.
func toNumeric(d wire.Money) pgtype.Numeric {
	coeff := new(big.Int).Set(d.Coefficient())
	if d.IsNegative() && coeff.Sign() > 0 {
		coeff.Neg(coeff)
	}
	return pgtype.Numeric{Int: coeff, Exp: d.Exponent(), Valid: true}
}

// fromNumeric decodes a Postgres numeric into a decimal. A NULL is not zero: it is
// a query that asked for a column the schema does not have, and reading it as a
// balance of zero would move money on the strength of a mistake.
func fromNumeric(n pgtype.Numeric) (wire.Money, error) {
	if !n.Valid {
		return wire.Zero, wire.ErrInvalid
	}
	if n.NaN || n.InfinityModifier != pgtype.Finite {
		return wire.Zero, wire.ErrInvalid
	}
	return decimal.NewFromBigInt(n.Int, n.Exp), nil
}

// Round each reservation before summing or subtracting it: subtracting an
// unrounded margin and later releasing a rounded row can create or destroy money.
func normalizeReservation(it *model.Item) {
	it.Margin = wire.Scale10(it.Margin)
	if it.PriceReject == nil && !it.Margin.IsPositive() {
		r := wire.Rejectf(wire.CodeValidation, "margin rounds to %s", it.Margin)
		it.PriceReject = &r
	}
}
