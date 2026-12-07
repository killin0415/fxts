# Database

Trading's own PostgreSQL. One database, three ledger tables and a balance movement
receipt table, owned entirely by this service. The column definitions live in `internal/repo/schema.sql` — that file is
the schema and is applied on every start (ADR-0007). This document explains what the
columns *mean*, why the types are what they are, and what to look at when something
looks wrong.

## Ownership

| | |
|---|---|
| Container | `fxts-trading-postgres`, `postgres:17` |
| Host/port | `127.0.0.1:5433` locally, its own volume, its own credentials |
| Database | `fxts_trading` |
| DSN | `DATABASE_URL`, no default — e.g. `postgres://fxts:fxts@127.0.0.1:5433/fxts_trading?sslmode=disable` |
| Pool | `DB_MAX_CONNS`, default 16 |

This is not the gateway's database and must not become one, and it is not the risk
engine's either. There is no `users` table here, and no foreign key that reaches outside
this database: `user_id` is an opaque owner label that trading stores and never
validates (ADR-0009). Both outside services get a read through views and a role with
SELECT on nothing else, which is the exception spelled out in ADR-0012, ADR-0013 and
"What other services read" below: they can project these tables, they cannot write them,
and no migration of theirs runs here.

Deployed against a server you already run rather than this container, the ownership
rules are the same and only the container goes away: `docs/fxts_trading/DEPLOY.md`, "Pointing it
at an existing PostgreSQL" covers what the role needs and how to give trading its own
database or schema.

## Tables

### `balance_movements`

Private, append-only receipts for successful `UPDATE_BALANCE` commands. Each row
holds the unique command ID, its account/user/source/timestamp/delta and the
absolute balance and quota returned by the update. The update and receipt commit
together. Concurrent deliveries serialize by command ID before comparing inputs;
even a collision between different accounts cannot move money a second time.
A rejection or rollback leaves no receipt. No read view exposes this table.

Do not prune receipts while the corresponding commands can be replayed. On
upgrade, stop old consumers and drain/confirm their committed offsets first; an
old balance has no history from which to reconstruct missing command IDs. Do not
replay pre-cutover deltas into the new service.

### `accounts`

Deleting an account must serialize with new positions. First lock the account
row (the same first lock used by placement); **then** check for open orders in
a fresh READ COMMITTED statement. The check must see any place that committed
while the delete waited. If there is an open order the account remains active
and the delete answers `ACCOUNT_HAS_OPEN_ORDERS`.

One row per trading account. `account_id` is the caller's UUIDv7, and it is the
idempotency key for `CREATE_ACCOUNT`.

| Column | Type | Meaning |
|---|---|---|
| `account_id` | `uuid` PK | Caller-supplied. Never minted here. |
| `user_id` | `uuid` | Opaque owner label. Indexed, never validated. |
| `balance` | `numeric(38,10)` | The operator's number plus realized PnL. |
| `quota` | `numeric(38,10)` | Free margin: balance minus the margin still locked by open orders. |
| `status` | `text` | `ACTIVE` or `DELETED`. Soft delete; the row is never removed. |
| `created_at`, `updated_at` | `bigint` | Unix nanoseconds, from the command envelope. |

`balance` and `quota` may both go negative. An operator can withdraw more than an
account holds, and trading neither clamps nor margin-calls — the risk engine decides
and says so with a `FORCE_CLOSE`.

`quota` is stored rather than recomputed from open orders because the check is on the
hot path: every order asks whether quota covers its margin, and summing open margins
per order would make that a read over a growing set. The cost is that the two columns
must be maintained together, which is why every test that moves money asserts the
invariant below.

### `orders`

One row per open position, created by `PLACE_ORDER`. `order_id` is the caller's
UUIDv7 and the idempotency key.

| Column | Type | Meaning |
|---|---|---|
| `order_id` | `uuid` PK | Caller-supplied. |
| `account_id` | `uuid` FK → `accounts` | Which account holds it. |
| `symbol` | `text` | 6-9 uppercase letters. |
| `side` | `text` | `BUY` or `SELL`. |
| `amount` | `bigint` | Integer units, `> 0` and `<= 1000000000`. Not money. |
| `order_quote` | `numeric(38,10)` | The price it opened at: ask for a BUY, bid for a SELL. |
| `margin` | `numeric(38,10)` | Collateral locked at open: `price × amount / 10`. |
| `status` | `text` | `OPEN` or `CLOSED`. This is the close-once guard. |
| `created_at`, `updated_at` | `bigint` | Envelope timestamp of the `PLACE_ORDER` that created the row. |
| `recv_at` | `bigint` nullable | When this process read the `PLACE_ORDER` off the broker. |
| `commit_at` | `bigint` nullable | When the transaction that inserted this row committed. |

`margin` is stored so a close releases exactly what was taken instead of recomputing
it from a price that has moved since.

`recv_at` and `commit_at` are the two ends of the delay this service owns. They are
this process's clock, unlike the other two columns, which is why they exist at all:
the envelope timestamp cannot tell you how long a command waited, and it cannot tell
you when its write became durable.

### `closes`

One row per closed position. `close_id` is the caller's UUIDv7 and the idempotency
key; `order_id` is unique, which is the second close-once guard.

| Column | Type | Meaning |
|---|---|---|
| `close_id` | `uuid` PK | Caller-supplied. |
| `order_id` | `uuid` UNIQUE FK → `orders` | One close per order, enforced here and not only by the status guard, so a bug in the guard cannot double-credit an account. |
| `account_id` | `uuid` FK → `accounts` | |
| `symbol` | `text` | Redundant with `orders.symbol`, kept for audit. |
| `amount` | `bigint` | Redundant with `orders.amount` on purpose: it is what was credited. |
| `close_quote` | `numeric(38,10)` | The price it closed at: ask for a long, bid for a short. |
| `balance_change` | `numeric(38,10)` | Realized PnL, and the only thing this close moved in balance. The margin is not in it — the margin went back to quota. |
| `source` | `text` | Who asked for the close: `GATEWAY_USER`, `GATEWAY_ADMIN`, `RISK_ENGINE`, `ACCOUNTCTL`, or the retired `USER` (ADR-0011). |
| `created_at` | `bigint` | Envelope timestamp of the close command. |
| `recv_at` | `bigint` nullable | When this process read the close command off the broker. |
| `commit_at` | `bigint` nullable | When the transaction that credited this close committed. |

### The two timing columns

`recv_at` and `commit_at` sit on `orders` and `closes`, the two tables a command
creates a row in. They answer, per row, the two questions the envelope cannot: how
long the command waited to reach us, and when its write became durable.

| Reading | Column | Whose clock |
|---|---|---|
| The producer sent it | `created_at` | The producer's, from the command envelope. |
| We read it | `recv_at` | This process's, at the moment the broker handed over the message. |
| It became durable | `commit_at` | This process's, at the moment `COMMIT` returned. |

`commit_at - recv_at` is what one transaction took from read to durable — queue wait
excluded, since that is `recv_at - created_at`. Neither column is an event field and
neither is a metric: they are per-row history, so an operator can ask which commands
sat, and which became durable slowly, for a specific account.

Three rules make them readable rather than merely present.

**A stamp belongs to the row its command created.** A close also flips its order to
`CLOSED`, and that update does not restamp the order: the order's pair says when the
order arrived and became durable, the close's pair says when the close did. The pair
therefore reads with `created_at`, never with `updated_at`.

**A command that wrote nothing writes no timing.** A replayed `PLACE_ORDER` or a
replayed `CLOSE_ORDER` echoes the stored row, so the original pair stays: overwriting
it would report a receive time for a command that created nothing and a commit for a
transaction that changed nothing. Redelivery is routine (`ADR-0001`), and a row that
repeated the pair on every redelivery would say the same command arrived twice.

**`commit_at` is written after the commit, by a second statement.** No transaction can
stamp the commit it is about to make, so the instant is taken once `COMMIT` has
returned and applied by one batched `UPDATE` — one statement for the rows that
transaction wrote (`internal/repo/timing.go`).
That write is a measurement, not money: it runs on its own short deadline so a
cancelled flush still records a commit that happened, and its failure is logged and
counted as `fxts_trading_commit_stamps_failed_total` rather than turning a committed
command into a failed one. `NULL` therefore means *this row's stamp never arrived* — a
crash between the two statements, or a stamp the database refused — and not that the
row is not durable. `recv_at` has no such window: the engine knows it before the
transaction starts, so it is written inside the transaction, next to the money.

Both columns are nullable for the same reason: a database that already holds rows
written before they existed gets them through `ALTER TABLE ... ADD COLUMN IF NOT
EXISTS`, and those rows have no observed value to fill in. Writing the current time
into them would invent readings nobody took (ADR-0018).

## What other services read

Three views, created by `schema.sql` on every start, granted to two read-only roles
that see nothing else (ADR-0012, ADR-0013). They are a published contract in the same
sense an HTTP response body is: renaming or dropping a column breaks every reader —
`fxts_gateway` today, and `fxts_risk` for the two it is granted — adding one does not,
which is why they list columns explicitly instead of `SELECT *`.

```
gateway_accounts   account_id, balance, quota, status, created_at, updated_at
gateway_orders     order_id, account_id, symbol, side, amount, order_quote, margin,
                   status, created_at, updated_at
gateway_closes     close_id, order_id, account_id, symbol, amount, close_quote,
                   balance_change, source, created_at
```

| Role           | May SELECT                                   | Why |
| -------------- | -------------------------------------------- | --- |
| `fxts_gateway` | all three views                              | `GET /accounts` and `GET /orders`, including order history |
| `fxts_risk`    | `gateway_accounts`, `gateway_orders`         | the whole book at startup; not `gateway_closes`, because a close's post-state reaches it on `fx.trades` (ADR-0013) |

- **No `user_id` in any of them.** The gateway owns the user↔account binding and
  filters by `account_id`; a copy of the owner here would be a second source of truth
  for a fact trading does not decide. The risk engine names no owner either
  (`docs/adr/fxts_risk/0002`).
- **No timing in any of them.** `recv_at` and `commit_at` stay out of the views: they
  measure how this service ran, which is not a fact either reader acts on, and putting
  them in the projection would make a published contract carry a number that is
  sometimes NULL for reasons the reader cannot interpret.
- **No translation.** Timestamps stay bigint nanoseconds and statuses stay `OPEN` /
  `CLOSED` / `ACTIVE` / `DELETED`. The gateway renders RFC3339 and lowercase at its own
  edge, so the view stays a column projection and cannot drift from the table.
- `security_invoker = false` is what lets the grants work: PostgreSQL 17 defaults views
  to invoker semantics, and neither role has SELECT on the views' base tables.
- Setup is one-time and out of band, and creates both roles:

```bash
psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' \
  -f backend/fxts_trading/scripts/readonly-role.sql
```

To see what the roles can reach. The script ends with that query, and a run of it on
2026-11-28 answered five rows — three for the gateway, two for the risk engine, and no
base table anywhere:

```
   grantee    |    table_name    | privilege_type
--------------+------------------+----------------
 fxts_gateway | gateway_accounts | SELECT
 fxts_gateway | gateway_closes   | SELECT
 fxts_gateway | gateway_orders   | SELECT
 fxts_risk    | gateway_accounts | SELECT
 fxts_risk    | gateway_orders   | SELECT
```

`gateway_closes` as the gateway's third row is the entire difference between the two
readers (`docs/adr/fxts_trading/0013`), and no row naming `accounts`, `orders` or `closes` is the
point of the whole check.

## The invariant

```
quota = balance − Σ(margin of orders with status = 'OPEN')      for every account
```

Every path that moves money maintains both columns in the same transaction, and every
integration test asserts this afterwards. To check it in a live database:

```sql
SELECT a.account_id, a.balance, a.quota,
       coalesce(sum(o.margin) FILTER (WHERE o.status = 'OPEN'), 0) AS locked
  FROM accounts a
  LEFT JOIN orders o ON o.account_id = a.account_id
 GROUP BY a.account_id, a.balance, a.quota
HAVING a.quota <> a.balance - coalesce(sum(o.margin) FILTER (WHERE o.status = 'OPEN'), 0);
```

No rows is the only acceptable answer. A row here means a transaction moved one
column and not the other, which is a bug in this service, not a state to reconcile.

## Types, and why

**Money is `numeric(38,10)`, never a float.** 10 fixed decimals, exact decimal
storage, matching `shopspring/decimal` coefficient-and-exponent on the wire so
nothing rounds on the way in (ADR-0006). A price at 5 decimals times an integer amount
divided by 10 is at most 6 decimals, and a realized PnL is at most 5, so the scale is
above everything the wire can produce. The one place Postgres can round is an
operator-supplied `balance` or `delta` carrying more than 10 decimals.

**Timestamps are `bigint` Unix nanoseconds, not `timestamptz`.** They come from the
command envelope and must compare exactly with the timestamps on the wire; a
`timestamptz` round trip normalizes them and would break "the row carries the time the
sender stamped". `updated_at` on a write is this process's clock, not the envelope's,
because it records when we applied rather than when it was asked.

This is a deliberate divergence from `fxts_gateway`, which uses `timestamptz` for its
own tables. The two services do not share a database, and their timestamps answer
different questions: the gateway's are wall-clock audit times, ours are wire values
that must survive a round trip unchanged.

**UUIDs are `uuid` columns.** Go uses the stdlib `uuid` package, matching the gateway;
pgx speaks `pgtype.UUID` instead, so `fxts_common/pguuid` is the only bridge —
`pguuid.To` and `pguuid.ToSlice` send an id, `pguuid.From` and `pguuid.MustFrom` read
one back, and `pguuid.Nullable` is what stores nothing rather than an id of zeroes.

## Indexes

| Index | For |
|---|---|
| `accounts_user_id` on `(user_id)` | An operator listing one user's accounts. Several accounts per user is expected. |
| `orders_account_status` on `(account_id, status)` | The delete guard ("does this account still hold positions?") and the view of one account's open positions. |
| `closes(order_id)` UNIQUE | The close-once guard, and the replay lookup: a redelivered close finds its row by `order_id`. |
| `closes_account_id` on `(account_id)` | One account's close history. |

## Constraints are load-bearing

The CHECK constraints and the unique index are the last line of defence, not
decoration: `orders.status IN ('OPEN','CLOSED')`, `closes.order_id UNIQUE`,
`amount > 0 AND amount <= 1000000000`, `margin > 0`, `order_quote > 0`,
`close_quote > 0`, and `source IN` the five names `wire.KnownSources` lists —
`USER`, `GATEWAY_USER`, `GATEWAY_ADMIN`, `ACCOUNTCTL`, `RISK_ENGINE` (`docs/adr/fxts_trading/0011`).

A constraint violation from a bug in the application is surfaced by the drain as a
business rejection — never retried as an infrastructure error — so a bug fails one
command and not a whole batch after a retry storm.

## Concurrency

Postgres is the serialization point (ADR-0002). The rules that keep it that way:

- **Lock order is fixed**: the account rows, ids sorted; then the order rows the batch
  touches, ids sorted; then, on the close path only, an unlocked read of the close
  history — replay diagnosis does not need to block a row it will not write. The batch
  path and the one-at-a-time drain take them in the same order, because two paths
  acquiring the same rows in opposite orders is exactly how `40P01` appears under load
  (ADR-0002, extended by ADR-0010).
- **Isolation is the default `READ COMMITTED`.** Guards are written as conditional
  statements or re-read under `FOR UPDATE`, so PostgreSQL re-checks them after the
  lock and sees the competing transaction's committed value. Serializable would cost
  more than it buys.
- **The read decides, the write asserts.** A batch reads the accounts and orders it is
  about to write, decides each item from those rows, and then writes with
  `UPDATE accounts SET quota = quota - $1 WHERE account_id = $2 AND quota >= $1`. If
  that statement affects no rows, the read was not true at the moment of writing: the
  transaction rolls back and drains, because nothing can name which item raced.
  `WHERE status = 'OPEN'` plays the same role on the close path.
- **`TX_TIMEOUT`** bounds one batch transaction (default 5s). A transaction that blows
  it is rolled back and the batch is drained item by item.

`DB_MAX_CONNS` bounds the pool. Two partition workers means at most two transactions are
open at a time in one instance, so the default 16 is headroom rather than a working set;
what has to be planned is the instances together staying under Postgres' own
`max_connections`. `fxts_trading_db_acquire_waits_total` tells you which limit is being
hit, and `fxts_trading_db_connections` shows what the pool is holding.

## What is deliberately not here

- **No `users` table.** Trading does not know what a valid user is, and does not
  pretend to (ADR-0009).
- **No universal dedupe table.** Orders and closes use their natural keys without
  another write on the order path (ADR-0001). Only balance deltas need independent
  receipts. Command timing rides on the rows themselves (`recv_at`, `commit_at`) rather
  than a `command_timing` table, because a command that wrote nothing has no timing to
  report and a separate table would have to be kept in step with rows that already
  describe themselves.
- **No timing on `accounts`.** An account row is state several commands move, so a
  single pair of stamps on it would only ever describe the last one — which is what
  `updated_at` already says. `UPDATE_BALANCE` and `DELETE_ACCOUNT` are timed by the
  metrics, not by a row.
- **No events table.** `fx.trades` is the notification; the rows are the record. A
  consumer that lost an event reconstructs the outcome from `orders` and `closes`
  using the ids its commands supplied (ADR-0008).
- **No quotes table.** Prices arrive on `fx.quotes` and live in memory only. A close
  stores the price it used, so quotes are never needed retrospectively.
- **No per-symbol leverage.** Leverage is fixed at 10 in code. Per-symbol leverage
  would need a symbols table and a decision about who owns it.

## Retention

Nothing deletes rows. `accounts` and `orders` are permanently the current state;
`closes` is permanently the history. Soft delete means an account is queryable after
deletion, which is what an audit needs. Growth is bounded by the number of positions
ever opened, so a long-lived deployment will want a retention decision for `closes`
before it needs one — that decision belongs in a new ADR, and no deletion exists yet.
