# fxts_risk

The risk engine. It holds the account book in memory, prices every open position
from `fx.quotes`, and publishes `FORCE_CLOSE` on `fx.orders` for any account whose
Margin Level has fallen to or below the stop-out level. `fxts_trading` executes the
close and records it; this service never writes to anyone's database.

Nothing here is a framework: `pgx`, two broker client libraries behind one seam, and
the standard library. The pieces all three services had each written once — the
envelope and the message shapes, the transport seam, the price cache, the log, the
operational server, the platform part of configuration — live in
`github.com/kurotail/fxts/backend/fxts_common` and are imported rather than forked
(`docs/adr/fxts_risk/0007`). What remains under `internal/` is the service: the account view,
the arithmetic, and the close claim.

## What it reads and what it writes

| Source            | Direction | Contents                                        |
| ----------------- | --------- | ----------------------------------------------- |
| `fx.quotes`       | consumes  | price batches: `bid`/`ask` per symbol           |
| `fx.trades`       | consumes  | one status event per command, OK or refused     |
| `fx.orders`       | produces  | `FORCE_CLOSE`, `source: RISK_ENGINE`            |
| `gateway_accounts` (Postgres, read-only) | reads | `account_id`, `balance`, `quota`, `status` |
| `gateway_orders`  (Postgres, read-only)  | reads | open positions: `symbol`, `side`, `amount`, `order_quote`, `margin` |

Those two views live in **trading's** database, under a role that can only `SELECT`
them. The gateway's `account_bindings` table is deliberately not readable: a liquidation
decided from the book needs no owner, and a liquidation waiting on a user lookup can be
blocked by a row this service has no business reading (`docs/adr/fxts_risk/0001`, `docs/adr/fxts_risk/0002`).

The wire shape of every message above is defined once, in `fxts_common/wire`, and
written out in `docs/fxts_common/MESSAGES.md`. This service reads it through the
contract's own parsers and refuses what they refuse, which is narrower than it used to
be (`docs/adr/fxts_risk/0010`).

## Three rules the code insists on

- **One goroutine owns the book, and Postgres decides nothing for it.** The snapshot
  read runs elsewhere, but the view and the decision run only on the loop's goroutine,
  so no race can make an account appear and disappear between pricing and planning.
  Postgres cannot arbitrate here because this service writes nothing and trading has no
  opinion about Margin Level (`docs/adr/fxts_risk/0001`).
- **Trading owns the book; risk decides when to close.** A valid success on
  `fx.trades` wakes a read of the affected accounts, not an update from the event
  payload. Trading checks order state when it executes a close; it does **not**
  recompute Margin Level. Replaying a withdrawal must not roll risk's balance
  back to the value before a later deposit.
- **An unknown is not a zero.** No fresh price for a symbol the account holds, or a
  balance never read, leaves the account `Undecided` and publishes nothing: a missing
  price would price a liquidation at zero and close a healthy account, and a balance
  never read is not the same as a balance of zero. A missing price is visible — it is a
  state, a metric and a log line, never silence.

## The shape of a decision

| Input | What the owner does |
| --- | --- |
| Quote batch | Update the cache and evaluate eligible accounts holding the affected symbols. No SQL runs on a quote tick. |
| Successful trade notification | Hold the named account, group affected IDs, and ask a worker to read their balances and open orders together. Install the result and evaluate with current prices. |
| Refusal of this engine's close | Update the pending claim according to the refusal code and retry policy. |
| Full reconcile | Refresh the book at startup and periodically. An overlapping full read cannot overwrite a newer scoped refresh. |

Trading commits before publishing a success. Reading its primary in one
read-only, repeatable-read transaction therefore returns the committed change
or a newer state, even when the notification predates this process. The engine
acknowledges the trade job only after the refresh and any required close publish
succeed. A database outage holds decisions for the affected accounts; unrelated
accounts continue on quotes. Full reconciles repair updates whose best-effort
notification never arrived. See [the replay-fence design](../../docs/review/risk-replay-fence.md).

## What it says out loud

A pass is written when it plans a close, cannot publish one, or sees a count move — the
accounts it could not decide, the accounts below the level. Nothing else is written every
tick, and a price feed on its own writes no log lines at all: running against a feed
sending five batches a second, this service wrote one line per `SYNC_INTERVAL`. The
numbers are for Prometheus, where the same facts are queryable and can be alerted on;
`docs/fxts_risk/ARCHITECTURE.md` lists every name this service exports.

`/healthz` says `ok` whenever the process is running, and `/readyz` says `ok` once the
startup gate has been passed and this process is watching the book (`docs/adr/fxts_risk/0008`).
Readiness is not assumed to be implied by the process existing: an orchestrator that
restarts a container wants to restart one that is slow, not one that is merely starting.
Stale quotes and `Unpriced` accounts stay out of both answers — they are the market's
state, not this process's health, and they are on `/metrics` where they can be alerted
on rather than guessed at from a status code.

## Run it

There is no compose file here. This service's database and topics are `fxts_trading`'s:
run that stack, create the read-only role with trading's
`backend/fxts_trading/scripts/readonly-role.sql`, and set `TRADING_DATABASE_URL` to that role on **trading's primary**. A lagging read
replica can return a state older than a notification. Each snapshot transaction
checks for recovery and refuses a PostgreSQL standby, even with both SELECT grants.

```bash
cp .env.example .env                  # .env is git-ignored
set -a; . ./.env; set +a
go run ./cmd/riskd
```

Every variable has a reason to exist, and none is required to be set:
`.env.example` says which variables each kind reads and what happens if it is missing.
What has no default is `MQ_KIND`, the endpoint of whichever transport it names, and
`TRADING_DATABASE_URL`. Guessing any of them means a process that looks healthy while
deciding nothing.

Startup is a gate rather than a best-effort attempt: the broker must be reachable, the
three topics must already exist, the database must answer, the role must have its grants,
and the first snapshot must read. Anything else exits with an operator-facing message
(`docs/adr/fxts_risk/0005`, `docs/adr/fxts_risk/0009`). A snapshot that reads successfully
and returns no rows is not one of those failures: an empty book warns and starts, because
restarting cannot provision an account (`docs/adr/fxts_risk/0011`).

The topics are not created here either — trading's stack creates them, and a risk
process that created one on its own would produce an unpartitioned `fx.orders`, which
breaks trading's partitioning silently (`docs/adr/fxts_risk/0009`). On Pulsar, a bare topic name is
asked about as `persistent://public/default/<name>`, which is where trading's topics
live, and a name already written as `persistent://<tenant>/<ns>/<name>` is used as given.

Under `MQ_KIND=pulsar` there is one more requirement: `PULSAR_ADMIN_URL`. The
`pulsar://` protocol answers neither of the two questions this service asks a broker —
whether the topics already exist, and how far behind this instance is — so it cannot
replace the admin URL (`docs/adr/fxts_risk/0009`).

`MQ_KIND` is required and must be `kafka` or `pulsar`. Both adapters are compiled into
this binary and the variable selects one, for the same reason it does in trading: the
guarantee this service needs is a cursor that moves only after the decision was
published, and Pulsar's negative acknowledgement satisfies that condition too. The
variable's name and its values are the same as trading's, so one deploy file sets both
services (`docs/adr/fxts_risk/0006`).

What that guarantee means per transport, and what each transport's cursor semantics
cost, is in `docs/fxts_risk/ARCHITECTURE.md`.

`STOPOUT_LEVEL` is the one number this service decides with, and it has a default —
`0.5`, half the initial margin. A value that is not a decimal, or that is not greater
than zero and at most 1, is a startup error rather than a default it fell back to:
`STOPOUT_LEVEL=10` would stop out the whole book on the first tick, and a liquidation is
not something to get from a number read through a float (`docs/adr/fxts_common/0005`). The
comparison is inclusive, so an account whose Margin Level is exactly the level is closed.

On `DEBUG_PORT` (8083 by default; `8081` is trading's and `8082` is trading's Pulsar
admin API, which this process has to reach under `MQ_KIND=pulsar`):

| Path            | What                                        |
| --------------- | ------------------------------------------- |
| `/healthz`      | `ok` whenever the process is running        |
| `/readyz`       | `ok` once the gate has been passed and the book is being watched |
| `/metrics`      | Prometheus: prices held and the age of the stalest one, accounts cached and unpriced, accounts evaluated and below the level per tick, closes published and pending, refusals by code, clock faults, messages the contract refused, state drift, sync failures, consumer lag, queue depth, and the process's own CPU and memory |
| `/debug/pprof/` | CPU and heap profiles                       |

`HOST` selects the address that answers the three paths; `127.0.0.1` is what a deploy
that binds narrowly is meant to ask for, and it is no longer the default (`docs/adr/fxts_risk/0008`).

Every metric carries this service's name, `fxts_risk_`, and they sit on the family's
one registry, so a dashboard that scrapes all three services gets process CPU and
memory for free alongside them.

## What it does when the data is wrong

| Situation                                   | Response                                       |
| ------------------------------------------- | ---------------------------------------------- |
| Event with no `account_id`                  | skipped in silence: trading omits it when it could not read the payload at all, and the zero UUID would name an account that exists |
| Valid success, including a duplicate or a close no longer in the view | refresh the account from the primary; do not infer current positions or balance from the payload |
| Status event with `user_id` set | ignore the owner field; a valid success still refreshes the named account |
| Scoped account read fails | keep affected accounts on hold and leave the trade job unacknowledged; unrelated accounts continue on quotes |
| Quota that does not match balance minus used margin | WARN capped at twenty accounts and `fxts_risk_state_drift_total`: reported, never repaired — the invariant is trading's to hold |
| A refusal of a close this service published | classified by code: retriable keeps the claim, permanent drops the position, clock faults counted loudly |
| Refusal with a code that cannot answer a risk close (`VALIDATION`, `UNKNOWN_COMMAND`, or none at all) | ERROR, the claim held for one `CLOSE_PENDING_TTL` and marked exhausted, so the next decision asks with a fresh `close_id` instead of the same one forever |
| Close publish failure                       | the job stays unacknowledged. On retry, re-evaluate current state and reuse the pending `close_id` if the close is still needed |
| Quote batch the contract refuses            | logged and counted, skipped: trading owns the dead-letter topics, and a second service writing to them would make it ambiguous who wrote the entry |
| Reconcile read failure                      | keeps the previous view, retries every `SYNC_INTERVAL` |
| View exceeds `QUOTE_QUEUE_MAX`              | drops the oldest quote job and counts it — deciding against the newest prices is safer than deciding against the oldest |

## Tests

```bash
go test ./...                        # unit: the loop against fakes, money, the price cache, the view, both adapters
go vet ./...
INTEGRATION=1 go test -tags integration ./...                       # needs the stack: real Postgres + Kafka
# the same loop against trading's Pulsar profile, needing only Pulsar and Postgres:
INTEGRATION=1 MQ_KIND=pulsar go test -tags integration ./internal/risk ./internal/repo
```

The unit tests cover what a fake can decide: the boundary at Level exactly `0.5`, a
missing or stale price deciding nothing, an account whose balance is unknown deciding
nothing, one burst per pass, nothing acknowledged until a publish succeeds (Kafka
commits, Pulsar acks, both only after it), a claim retried under the same `close_id`
with a fresh `command_id`, attempts exhausted, a permanent refusal dropping the
position, a reconcile replacing the view without losing live claims, a quote queue that
drops the oldest rather than blocking, and a summary line a price feed cannot force.
Both transports are reached through `fxts_common/broker`, so the loop is tested against
either adapter and neither needs a broker to prove it will not create a topic: a
producer refuses to be built without the set the gate verified, a publish refuses a
whole burst containing an unverified name, and a consumer refuses its topic list.

What a fake broker admin API proves about the Pulsar adapter — a bare name asked about
as `persistent://public/default/…`, the gate refusing an admin it cannot reach without
calling any topic missing, a subscription the broker never named being absent from lag
rather than zero, one `Job` per message acknowledged only by `Commit` — is in
`fxts_common/broker/pulsar` and its tests, which is where that code now lives.

The integration tests cover what only real infrastructure answers: that a `FORCE_CLOSE`
survives a broker with its key and header intact, that a group resumes from committed
offsets rather than starting again from the beginning, that the `fxts_risk` role can read the two
views and nothing else, and — in `internal/risk` — the whole loop: an open position read
from the view, a close published the way the engine publishes it, trading's answer on
`fx.trades`, and the refreshed book afterwards agreeing with trading. They share one way to ask
"may I run?" and one set of defaults — `fxts_common/itest` — so the test that needs the
same stack as trading does not re-decide where it is (`docs/adr/fxts_risk/0007`). That last test
really closes a position, so it only runs when `INTEGRATION=1` says so, and it follows
`MQ_KIND` — the same loop, on either broker. Each adapter's own no-create rule against a
real broker is checked in `fxts_common/broker/{kafka,pulsar}`.

Against a real Pulsar broker, `fxts_common/broker/pulsar` also pins what a fake could
only assert: that a `Key_Shared` subscription routes one account's events to one
consumer in the order they were written, that an acknowledged message does not come back
and a nacked one does, and that the backlog the admin API reports is the number
`fxts_risk_consumer_lag` shows. Those tests name a subscription unique to their run and
delete it afterwards through the admin API, because the client cannot unsubscribe a
shared cursor and a leftover subscription keeps retaining messages for a consumer that
never arrives. They ignore messages they did not publish: a live trading puts its own
events on `fx.trades`, and a count that included them would fail depending on whether
anyone was trading.

## What is deliberately not here

One stop-out threshold and no margin-call warning; no partial closes; no user or owner
anywhere — a `FORCE_CLOSE` names an `account_id` and no owner, which the contract calls
`wire.UserUnknown` (`docs/adr/fxts_risk/0002`); no second instance, no leader election, no
sharding (`docs/adr/fxts_risk/0004`); no database of its own; no per-account or per-symbol metric
labels; no bound on the price cache, because the book is bounded by trading rather than
by a number someone has to keep correct; no dead-letter producer, because trading owns
those topics. `docs/fxts_risk/ARCHITECTURE.md` has the reasons.
