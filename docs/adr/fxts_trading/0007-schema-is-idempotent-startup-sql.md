# 7. The schema is idempotent startup SQL

Status: accepted. The later balance movement receipt is an additive fourth table,
created by the same startup SQL (see the amendment to ADR-0001).

## Context

The service owns exactly three tables — `accounts`, `orders`, `closes` — and nothing
else. It boots in a container, against a database that may be empty or may already be
populated, and the deploy path must not depend on a migration step that can be
skipped, run twice, or run against the wrong database.

The sibling `fxts_gateway` already applies an idempotent `schema.sql` at startup, and
its environment names, config package and logger are mirrored here on purpose: two
services that are set up the same way are two services an operator can reason about.

## Decision

Ship `internal/repo/schema.sql` embedded, and apply it on every start. Every statement
is `IF NOT EXISTS`.

- Booting against a fresh database and booting against a populated one runs the same
  SQL, and neither can fail because a table already exists.
- No migration tool, no version table, no migration history. The service owns these
  three tables and no other system writes them.
- Timestamps are `bigint` Unix nanoseconds, taken from the command envelope, so a
  stored timestamp compares exactly with the timestamp on the wire. The gateway uses
  `timestamptz` for its own tables; that divergence is deliberate and recorded in
  `docs/fxts_trading/DATABASE.md`.
- Every guard that protects money is a `CHECK` or a unique index, not only application
  logic: `orders.status IN ('OPEN','CLOSED')`, `closes.order_id UNIQUE`,
  `amount > 0 AND amount <= 1000000000`, `margin > 0`.

## Consequences

- There is no schema version to consult. Reading `schema.sql` is reading the schema —
  which is the point, and why `docs/fxts_trading/DATABASE.md` describes the meaning of the columns
  rather than duplicating their definitions.
- Changes are additive only. A new column gets its own `ADD COLUMN IF NOT EXISTS`; a
  rename, a type change or a dropped column needs a written plan and a deliberate
  deploy, because idempotent SQL cannot express a migration and pretending otherwise
  produces a service that silently keeps the old shape.
- The CHECK constraints are the last line of defence and they are load-bearing: a bug
  in the close-once guard cannot double-credit an account while `closes.order_id` is
  unique. A constraint violation from a bug is surfaced as a business rejection by the
  drain, not retried as infra.
- Booting is a schema check with side effects, so a misconfigured `DATABASE_URL`
  creates tables in the wrong database rather than failing loudly. That is the same
  trade the gateway makes; `DATABASE_URL` has no default for that reason.
- Column comments in `schema.sql` document the balance-versus-quota rule at the row
  where the distinction is easy to get wrong. `psql` shows them, so an operator
  inspecting the database reads the contract, not folklore.
