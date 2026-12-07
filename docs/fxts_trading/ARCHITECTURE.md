# Architecture

The shape of the system and the reasoning behind it. Nothing here duplicates the
detail documents:

| Question                                     | Where the answer is   |
| -------------------------------------------- | --------------------- |
| What do the words mean here?                 | `GLOSSARY.md` |
| What is on the wire?                         | `docs/fxts_common/MESSAGES.md` |
| What is in the database, and why those types? | `docs/fxts_trading/DATABASE.md`   |
| Why is a decision made this way?             | `docs/adr/fxts_trading/0001…0017` |
| How do I run it?                             | `fxts_trading/README.md`           |
| How do I measure it, and what can a laptop prove? | `docs/fxts_trading/MEASUREMENT.md` |

## The shape

One binary, `cmd/tradingd`, on several machines. It consumes commands, applies them
to its own Postgres, and publishes one status event per command.

```
fx.orders ─┐
fx.accounts ┼─► consumer ─► engine (queue → batch → flush) ─► repo (Postgres) ─► fx.trades
fx.quotes ─┘        ▲                                             │
                    └── quote cache (broadcast, atomic snapshot)  └─► <topic>.dlq
```

- **One engine per command topic** (`internal/exec`): `fx.orders` and `fx.accounts` each
  have their own queue, their own transactions, their own view of what they answered.
  A shared group splits each topic's partitions across instances, so a blocked worker
  stalls the partitions this instance holds on that topic and leaves the other topic —
  and the other instances — alone.
- **One seam to the broker** (`fxts_common/broker`). Kafka (franz-go) and Pulsar
  (pulsar-client-go) are both compiled in; `MQ_KIND` picks one in `main` at startup
  (`docs/adr/fxts_common/0002`). Above the seam there are no offsets, no partitions as
  objects, no subscription types — only `Job` and `Job.Commit`.
- **`exec` never imports `repo`.** It talks to an `Applier` interface, so the whole
  engine is unit-testable without a database, and the integration tests are where the
  decisions Postgres actually makes get proved. The `Item` the engine hands down and
  the `Outcome` it answers with belong to `internal/model`, which is the database-side
  vocabulary over the wire's types, so the seam needs no import in either direction.
- **Quotes are broadcast** (every instance sees every price) and **commands are
  partitioned** (6 partitions keyed by `account_id`). Both are contracts, so the
  compose stack creates topics itself — `rpk` on the Kafka profile, `pulsar-admin` on
  the Pulsar one, since that broker's HTTP admin has no way to create partitions — and
  the process refuses to start on a name it could not confirm
  (`docs/adr/fxts_common/0003`). An auto-created topic silently has one partition,
  which caps throughput and puts every account on one worker.

## Money

`shopspring/decimal` in Go, `numeric(38, 10)` in Postgres, decimal strings with
exactly 10 decimals on the wire. No `float64` in the money path or the parse path.

Two numbers per account, and mixing them up is the easiest way to get this wrong:

- **balance** — the operator's number plus realized PnL.
- **quota** — free margin: `balance − Σ(margin of OPEN orders)`.

| Command                        | balance moves by                    | quota moves by              |
| ------------------------------ | ----------------------------------- | --------------------------- |
| `CREATE_ACCOUNT`               | `+balance`                          | `+balance`                  |
| `UPDATE_BALANCE`               | `+delta`                            | `+delta`                    |
| `PLACE_ORDER`                  | nothing                             | `−margin`                   |
| `CLOSE_ORDER` / `FORCE_CLOSE`  | `+balance_change` (the PnL)         | `+balance_change + margin`  |

Margin is collateral, not a fee: a place never touches balance, and a close returns
the margin to quota — crediting it to balance as well pays the same money twice. Both
columns may go negative. There is no clamping and no margin call, because the risk
engine decides that and says so with a `FORCE_CLOSE`.

The invariant `quota = balance − Σ(open margins)` is asserted by every test that moves
money, and `docs/fxts_trading/DATABASE.md` carries the SQL to check it in a live database.

Leverage is fixed at 10. `amount` is integer units (> 0, ≤ 1e9), not money. A BUY
opens and closes at the ask, a SELL at the bid.

## Reliability

At-least-once in both directions, with the row's own primary key as the idempotency
key for orders and closes. Each successful balance delta instead has a private
receipt keyed by `command_id`. No transactional producer and no DLQ for failures.

- Acknowledge after the transaction commits *and* after the `fx.trades` publish.
- `account_id`, `order_id`, `close_id` are caller-supplied UUIDv7s and the service
  never mints an id, so redelivery collides with the row it already wrote and is
  answered `OK` from the stored row — never recomputed at a price that has moved. A create
  replay reports `data.duplicate: true`; a close replay omits post-state. A balance
  movement replay returns the absolute post-state stored in its receipt.
- A publish failure is logged, counted (`fxts_trading_produce_failures_total`) and dropped:
  the row is the durable record, so a lost event is recoverable from `orders` and
  `closes` (`docs/adr/fxts_trading/0008`).
- Only uninterpretable messages are dead-lettered: unparseable payloads and unknown
  `command_type`. A business rejection gets an event, not a DLQ.
- A flush that runs out of its shutdown budget answers what it can and does not
  acknowledge, so one command can be reported `FAILED` and then `OK` on redelivery.
  That is in the contract (`docs/fxts_common/MESSAGES.md`), not a bug.

## Concurrency

Postgres decides. Every guard is evaluated in SQL after the row lock is held;
partitioning is for ordering and locality, never for correctness (`docs/adr/fxts_trading/0002`).

- Lock order is fixed — account rows sorted, then order rows sorted, then the close
  history as an unlocked read — on both the batch path and the drain path, because two
  paths taking the same rows in opposite orders is how `40P01` appears at thousands of
  requests per second.
- Isolation is the default `READ COMMITTED`. Guards are conditional statements or
  re-reads under `FOR UPDATE`.
- The process holds no account state. There is no cache to be stale, no invalidation to
  get wrong, and nothing in memory that can accept an order Postgres would refuse
  (`docs/adr/fxts_trading/0010`). The quote cache is the only state the engine owns, because a price is
  not a fact about an account.

## Batching and failure taxonomy

A flush is three transactions in a fixed order — places, then closes, then account
commands — so a close whose order was created in the same flush can see it. Triggers:
`BATCH_MAX_MSGS` (100) or `BATCH_MAX_AGE` (5ms).

A place or close batch reads the rows it is about to write, under the locks it is about to
take them under, and decides every item before it writes anything (`docs/adr/fxts_trading/0010`). What
it can commit, it commits — one guarded `UPDATE accounts`, then a `COPY` of the accepted
rows — and what it cannot, it answers per item, in arrival order, with the code that names
the reason. A refusal is an event inside a transaction that committed.

Two rules bound what a batch may decide, and they are the only place the flush's contents
matter: an account is judged against the total demand this flush makes of it, so orders
that fit only together are refused together rather than accepted in arrival order; and one
id writes one row, however many copies of it arrive, so margin is taken once and every copy
reports what the copy that wrote reported.

- The account-command batch is the exception, and deliberately all-or-nothing: a
  conditional statement cannot say whether an account was missing, deleted, or holding
  positions. It rolls back and the drain names each command. Provisioning is not the hot
  path, so diagnosis is worth the rollback there.
- `model.ErrRollback` is what the batch cannot diagnose: the guarded write affecting no rows
  after the locked read promised it would, a unique index the read did not see, a
  transaction timeout. Those roll back and drain, in arrival order, each item diagnosed.
- Infra errors — `40001`, `40P01`, connection loss (`exec.IsInfra`) — are retried up
  to `RETRY_ATTEMPTS` with jittered backoff, then answered `FAILED`.
- Close arithmetic is computed inside the transaction from the order row, because that
  row is the only trustworthy source of the side, the amount and the price the order
  opened at. The quote is fetched after that read, so a close cannot be priced from a
  snapshot the engine held when the message arrived.

## Conventions the three services share

`DATABASE_URL`, `DB_MAX_CONNS`, `HOST`, `DEBUG_PORT`, `LOG_LEVEL`; an `internal/config`
that reads the platform through `config.LoadPlatform` and keeps its own settings
beside them; a `log/slog` text logger; an idempotent `schema.sql` applied at startup
(`docs/adr/fxts_trading/0007`); `.env.example` with a gitignored `.env`; a `podman compose` stack;
metric names prefixed `fxts_trading_` (`docs/adr/fxts_common/0007`). These are the
conventions `fxts_common` exists to hold, so three services set up the same way are
three services an operator can reason about.

## Where this diverges from the original spec, and why

The original sketch is the source of the wire contract. These are the places it was
wrong, incomplete, or unsafe to follow literally.

| The spec said                       | What is built                        | Why                                                                    |
| ----------------------------------- | ------------------------------------ | ---------------------------------------------------------------------- |
| `source: "API_GATEWAY"`             | `GATEWAY_USER` \| `GATEWAY_ADMIN` \| `ACCOUNTCTL` \| `RISK_ENGINE` (+ retired `USER`) | The rule that matters is who may `FORCE_CLOSE`, and that stays `RISK_ENGINE` alone. The rest is attribution: which publisher, and which of the gateway's roles (`docs/adr/fxts_trading/0011`). |
| the gateway reads trading's state   | three `gateway_*` views, read-only roles | The spec never said how a balance is read. Views plus SELECT-only grants keep trading's tables out of both readers' reach while giving each a real read: the gateway gets the three projections it answers from (`docs/adr/fxts_trading/0012`), the risk engine gets the two that are its whole book — and not `gateway_closes`, whose post-state it already receives on `fx.trades` (`docs/adr/fxts_trading/0013`). |
| `"qoutes"`, symbol `EGBPUSD`        | `quotes`, `GBPUSD` | Both were typos. Neither is accepted: the field is only ever `quotes`. A producer still carrying `qoutes` publishes an empty batch, so its symbols answer `NO_QUOTE` — a visible misspelling on the producer is better than a trading service that guesses at field names. |
| `CREATE_ACCOUNT` has no `account_id`| requires `account_id`                | It is the idempotency key and the partition key. Without it a replayed create makes a second account. |
| `orders.order_side`, `closes.order_side` | `side`                          | One name for one concept across the wire and the row.                  |
| BUY realizes `(bid − order_quote) × amount` | BUY realizes `(ask − order_quote) × amount` | The spec priced a long's exit at the bid, which is where a *short* is exited. A long closes where a long can actually close. |
| "Cannot delete if there are orders" | only **open** orders block deletion  | Closed positions are history; refusing them would mean an account that ever traded could never be removed. |
| `closes.order_id` non-unique        | `UNIQUE`                             | Two closes crediting one order is the money bug the whole design guards. The index makes it structurally impossible. |
| `numeric` untyped                   | `numeric(38, 10)`                    | An exact scale is what makes "what we write is what we read back" true, which is what lets a replay report the stored row. |
| no `status` on orders or accounts   | `orders.status OPEN\|CLOSED`, `accounts.status ACTIVE\|DELETED` | The close-once guard and the delete guard need state, and deletion has to be soft for audit. |
| no freshness rule                   | `QUOTE_MAX_AGE`, `CMD_MAX_AGE`, `CMD_MAX_SKEW` | A stale price is not a cheap price, it is no price. Replaying a minute-old order against today's market trades a market the sender never saw. |
| quotes consumed like commands       | broadcast to every instance          | A partitioned quote feed leaves a worker unable to price a symbol it never received (`docs/adr/fxts_trading/0004`). |
| `DELETE_ACCOUNT` hard delete implied| soft delete                          | Trading must be able to answer what an account was.                    |
| `closes … ON DELETE CASCADE`        | no `ON DELETE` clause at all — PostgreSQL's `NO ACTION` refuses a delete whose row is still referenced, and nothing deletes anything | Cascade would erase the audit record of a position because an account was removed. |
| no dedupe rule                      | natural keys                         | The spec's flow re-publishes success messages; without keys, redelivery pays twice (`docs/adr/fxts_trading/0001`). |

## What is deliberately not here

- No margin call, no clamping, no per-symbol leverage table.
- No transactional producer, no universal command ledger, no retry or DLQ for business failures.
- No `user_id` validation: trading owns its own database and has no way to know what a
  user is (`docs/adr/fxts_trading/0009`).
- No retention policy for `closes`; that decision belongs in an ADR, not in code.
- Pulsar satisfies the same `broker` contract and has been run on this machine against
  the `--profile pulsar` stack — the one-shot that creates its topics, its namespace
  policies and its healthcheck included, as `docs/fxts_trading/DEPLOY.md` records. What is still
  untested is a Pulsar cluster rather than a standalone, and authentication, which
  neither transport has here.
