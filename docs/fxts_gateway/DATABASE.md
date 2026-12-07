# Database

One Postgres 17 instance of this service's own, three tables, one DDL file.
`internal/repo/schema.sql` is embedded into the binary and applied at every startup, so
a fresh database is ready the first time the process connects and a restart is a no-op.
Every statement is idempotent: `CREATE TABLE IF NOT EXISTS` and
`CREATE UNIQUE INDEX IF NOT EXISTS`.

There is no migration tool yet. `docs/fxts_gateway/TODO.md` covers what happens the first time a
column has to change.

The gateway also **reads a second database**: `fxts_trading`'s, through three views, as
a role that can write nothing. That pool is `TRADING_DATABASE_URL` and it has its own
section below; nothing in this file's DDL touches it.

## users

```sql
CREATE TABLE IF NOT EXISTS users (
    id            uuid PRIMARY KEY,
    username      text NOT NULL CONSTRAINT users_username_unique UNIQUE,
    email         text NOT NULL,
    password_hash text NOT NULL,
    role          text NOT NULL DEFAULT 'user' CONSTRAINT users_role_allowed CHECK (role IN ('user', 'admin')),
    status        text NOT NULL DEFAULT 'active' CONSTRAINT users_status_allowed CHECK (status IN ('active', 'suspended')),
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS users_email_lower_unique ON users (lower(email));
```

**`id`** is a UUIDv7 generated in Go, not by the database. It is the identity
every token claim carries, so it is immutable: renaming an account updates
`username` and leaves `id` alone, which is why existing tokens keep working.
UUIDv7 sorts by creation time, which keeps the primary key b-tree appending
instead of scattering inserts.

**`username`** is stored lowercase because that is how it is matched on login.
The endpoint normalizes before the service is asked to insert, so the unique
constraint is the whole case-insensitivity story and no index expression is needed.

**`email`** is stored exactly as the user typed it — that is the address they
will want to see — while uniqueness is enforced by an expression index on
`lower(email)`. Storing the normalized form would be one less index, but it
would also make the display address wrong.

**`password_hash`** is a bcrypt hash. No plaintext ever reaches this layer: the
service hashes before calling the repository, and the hash is never serialized
into a response.

**`role`** and **`status`** are `CHECK`-constrained rather than booleans, because
both are enums a future release will grow: an admin role that public signup
cannot request, and a suspension state that blocks writes without deleting the
account. There is no `deleted` state: deletion is a real `DELETE`, and a status
value that meant "gone" would need every query to remember it.

**`created_at` / `updated_at`** are `timestamptz` defaults set by the database,
so a direct SQL edit cannot leave them unset. `updated_at` is bumped by the two
statements that change a row.

## refresh_tokens

```sql
CREATE TABLE IF NOT EXISTS refresh_tokens (
    jti        text PRIMARY KEY,
    user_id    uuid NOT NULL UNIQUE REFERENCES users(id) ON DELETE CASCADE,
    expires_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
```

The `UNIQUE` on `user_id` is the design decision, not an index choice: it means
one active refresh token per user, so a new login is an upsert that evicts the
previous session, and rotation swaps one row for another instead of appending
history.

`jti` is the primary key because that is what a presented token is matched on.
`expires_at` mirrors the token's own claim, which makes expired rows findable
for cleanup. `created_at` records when the current session started.

Nothing stores the refresh token itself — only its id. A database dump therefore
does not contain anything an attacker can present.

`ON DELETE CASCADE` is what makes account deletion safe: `DELETE FROM users`
cannot leave a refresh row behind, so the repository does not need a second
statement and cannot forget one. The `expires_at` column is not enforced against
the row on read: an expired refresh token fails signature-and-claim verification
before the database is consulted, and rotation is keyed on `jti`.

Instead of enforcing expiry on read, the server purges dead rows in the
background every `TOKEN_SWEEP_INTERVAL` (default 5 minutes), deleting rows whose
`expires_at` is older than five seconds before now. That grace is the whole
design: it outlasts the token's own clock so a purge can never delete the row
under a refresh token that is still usable. The cutoff is computed by this
process because `expires_at` is written by the same clock — comparing it against
Postgres's `now()` would put two clocks on one value. An interval of `0` turns
the purge off and logs a warning at startup. There is no index on `expires_at`:
with one row per user the table is bounded by account count, so a sequential
scan is the cheaper plan.

## account_bindings

```sql
CREATE TABLE IF NOT EXISTS account_bindings (
    account_id uuid PRIMARY KEY,
    user_id    uuid NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    alias      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS account_bindings_alias_lower_unique
    ON account_bindings (user_id, lower(alias));

CREATE INDEX IF NOT EXISTS account_bindings_user_id ON account_bindings (user_id);
```

This is the ownership record for every trading account, and the only one
(`docs/adr/fxts_gateway/0002`). `fxts_trading`'s `gateway_*` views deliberately have no
`user_id` column: the binding is decided here, and a second copy over there would
be a fact two services can disagree about.

**`account_id`** is minted by `cmd/accountctl`, not by the database and not by a
user, and is the same UUIDv7 `fxts_trading` keys its own account row by. It is the
primary key because it is what an order command names and what a read is filtered
by.

**`user_id`** references `users(id)` with `ON DELETE RESTRICT`. That restriction is
the deletion guard: `DELETE /users/me` on a user who still has accounts answers
`409 accounts_exist`, because deleting the row would orphan money state in another
database — a `CASCADE` could not undo that, and no `DELETE_ACCOUNT` command exists
yet to tell trading.

**`alias`** is the one mutable column, and the only thing `PUT /accounts` can
change. It is a label for the owner: trading does not know it exists. Length and
control characters are checked in `internal/service`, not by a `CHECK`, because the
rule is a rendering concern (a newline in an alias breaks the log line the moment
someone prints it) and the error a client needs names the field.

Uniqueness is per user and compared on `lower(alias)`, the same way email is:
`My Account` and `my account` are one label to a human reading a list. The stored
value keeps the case the caller typed. The index name is what `internal/repo` maps
SQLSTATE `23505` back from, so the service answers `409 alias_taken` without ever
seeing a constraint name.

`account_bindings_user_id` exists because `GET /accounts` is the common read: one
user's whole list, ordered by `created_at`.

## Queries

Everything against this service's own database goes through `pgxpool` with
`DB_MAX_CONNS` (default 10). Rotation is an in-place compare-and-update:

```sql
UPDATE refresh_tokens SET jti=$3, expires_at=$4, created_at=now()
 WHERE jti=$1 AND user_id=$2
 RETURNING 1;
```

Login stores its one refresh row only while the verified password hash still
matches an active user, holding a shared row lock through that upsert. Password
change takes the conflicting row lock, verifies the old hash, updates it and
deletes the refresh row before committing. A failed revoke rolls back the hash.
Omitted profile fields are retained by the UPDATE itself, not copied from an
earlier read. Account rename locks and checks its owner's current status before
updating the alias.

Other operations include signup, logout by token ID, and the purge,
which is bounded per call because Postgres has no `DELETE ... LIMIT`:

```sql
DELETE FROM refresh_tokens
 WHERE jti IN (
     SELECT jti FROM refresh_tokens WHERE expires_at < $1 LIMIT $2
 )
```

The worker calls it in batches of 1000, up to 50 batches per tick, and stops at
the first batch that deletes less than a full batch. Whatever is still there
waits for the next tick. On shutdown it finishes the batch already in flight —
one batch, with the same ten-second budget as an in-flight request — and starts
no new one, and the process joins the worker before closing the pool, so no
statement ever reaches a closed pool.

Unique violations are mapped to named errors by constraint name, so
`internal/service` never sees a Postgres concept and the HTTP layer can answer
`409 duplicate_username` or `409 duplicate_email`.

## Reading fxts_trading

`GET /accounts` and `GET /orders` answer from `fxts_trading`'s database, through
three views it publishes for this service and nothing else:

```
gateway_accounts  account_id, balance, quota, status, created_at, updated_at
gateway_orders    order_id, account_id, symbol, side, amount, order_quote,
                  margin, status, created_at, updated_at
gateway_closes    close_id, order_id, account_id, symbol, amount, close_quote,
                  balance_change, source, created_at
```

No view has a `user_id` column, and that is the point: identity is this service's
decision (`docs/adr/fxts_gateway/0002`), and a view that carried it would invite a join on a
column the other service does not own.

The role is created by `backend/fxts_trading/scripts/readonly-role.sql` and has SELECT on
those three views and nothing else — no tables, no other schema, no writes. A write
from this pool fails in the database with `42501` rather than in review, and
`internal/repo/views_test.go` asserts that.

```
TRADING_DATABASE_URL=postgres://fxts_gateway:gateway-read@127.0.0.1:5433/fxts_trading?sslmode=disable
TRADING_DB_MAX_CONNS=5
```

The ceiling is 5 because the role itself has a connection limit of 20 in trading's
grant; a bigger pool here would only lose connections faster.

Startup checks three things in order, and refuses to serve if any fails: the pool
connects (`Ping`), the three views exist as views or materialized views, and no
*table* is standing in for them. A base table named `gateway_accounts` would mean
somebody copied the shape rather than publishing it, and a copy drifts from the real
thing in silence — so `TradingDB.RequireViews` only accepts `relkind` `v` or `m`, and a
table is reported as missing, with the fix in the same sentence:
`repo: fxts_trading's database has no view gateway_accounts, gateway_orders,
gateway_closes; start fxts_trading once and run
backend/fxts_trading/scripts/readonly-role.sql`.

What a request reads:

```sql
SELECT a.account_id, a.balance::text, a.quota::text, a.status, a.created_at,
       coalesce(o.open_orders, 0), coalesce(o.used_margin::text, '')
  FROM gateway_accounts a
  LEFT JOIN (
      SELECT account_id, count(*) AS open_orders, sum(margin) AS used_margin
        FROM gateway_orders WHERE status='OPEN' AND account_id=ANY($1)
       GROUP BY account_id
  ) o USING (account_id)
 WHERE a.account_id=ANY($1);
```

The ids are the caller's bindings. One PostgreSQL statement supplies the balance,
quota, count and locked margin for both list and rename responses: an order that
commits during the read cannot affect just half of the answer. A missing account
stays unprovisioned and returns null money. A provisioned account with no open
orders returns zero open orders and `"0.0000000000"` used margin
(`docs/adr/fxts_gateway/0017`).

Order pages join the close in one statement, inside trading:

```sql
SELECT o.order_id, o.account_id, o.symbol, o.side, o.amount,
       o.order_quote::text, o.margin::text, o.status, o.created_at,
       c.close_id::text, c.close_quote::text, c.balance_change::text, c.source, c.created_at
  FROM gateway_orders o
  LEFT JOIN gateway_closes c ON c.order_id = o.order_id
 WHERE o.account_id = ANY($1)
   AND ($2::text = '' OR o.symbol = $2)
   AND ($3::text[] IS NULL OR o.status = ANY($3))
   AND ($4::bigint = 0 OR (o.created_at, o.order_id) < ($4, $5::uuid))
 ORDER BY o.created_at DESC, o.order_id DESC
 LIMIT $6
```

`$5` is the previous page's last `order_id`, which makes the keyset strict: two orders
written in the same nanosecond cannot straddle a page boundary, and no offset can
repeat or skip a row while trading keeps writing. `LEFT JOIN` is why a closed order
reports its close in the same entry, and why an open one reports `"close": null`.
Orders on a deleted account still appear: history outlives the account.

Money is read as `col::text`. A `numeric(38,10)` cast to text keeps its declared
scale, so `1000000` comes back as `1000000.0000000000` and no decimal arithmetic or
float ever enters this path; the contract's scale is 10 for every service in this
family (`docs/adr/fxts_common/0005`). Timestamps are `bigint` nanoseconds, turned into
`time.Time` with `time.Unix(0, nanos)` and rendered as RFC 3339 at the API edge.

A failed read maps to `503 trading_unavailable`, never to an empty list or a missing
order: an outage must not look like "you have nothing", and `ErrTradingDown` keeps the
driver's message wrapped for the log while the response stays a code.

## Ids across the wire

Pgx has no codec for the standard library's `uuid.UUID`, and this service uses the
standard library's type rather than a second UUID library — so `fxts_common/pguuid` is
the only thing between them: `pguuid.To` and `pguuid.ToSlice` send an id as
`pgtype.UUID`, and `pguuid.From`/`MustFrom` read a column back into a `uuid.UUID`. That
is why the queries above name `account_id` plainly instead of casting it to text, and
why an id is never re-parsed from a string on the way in or out. A uuid that is not a
uuid is refused at the edge before any of this runs (`docs/fxts_gateway/API.md`).

## Local development

`compose.yaml` runs Postgres on `127.0.0.1:5432` with role, password, and
database all named `fxts`, and keeps the data in a named volume:

```bash
podman compose up -d
podman compose logs -f postgres
podman compose down          # keeps the volume
```

That is the DSN for local work:

```
postgres://fxts:fxts@127.0.0.1:5432/fxts?sslmode=disable
```

The compose file binds to `127.0.0.1` only, so the database is unreachable from
outside the machine. TLS termination for the gateway is nginx's job; Postgres
stays behind it. None of this is a deployment shape: a database someone else
already runs is `docs/fxts_gateway/DEPLOY.md`, including the dedicated-schema option and the
pooler setting this container does not need.

The second database is not in this compose file, and cannot be: it is
`fxts_trading`'s own container, on `127.0.0.1:5433`, with its own schema and its
own owner. The gateway reads it as the role
`backend/fxts_trading/scripts/readonly-role.sql` creates, which exists only after trading
has applied its schema once:

```bash
# in a fxts_trading checkout
podman compose up -d postgres
go run ./cmd/tradingd        # applies the schema, including the gateway_* views
psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' \
  -f backend/fxts_trading/scripts/readonly-role.sql
```

Without that script the gateway's startup check fails and names it, rather than
answering `503` to a user's first `GET /accounts`.

To start from scratch:

```bash
podman compose down -v
```

`internal/repo/views_test.go` needs all three DSNs — this service's, the read-only
one, and trading's owner for seeding — and skips when any of them is unset. See
`docs/fxts_gateway/TODO.md` for what that leaves untested.
