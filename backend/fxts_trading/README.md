# fxts_trading

A trading service. It consumes commands from a message broker, applies them to its own
Postgres, and publishes the outcome of every command on `fx.trades`. It is built for
thousands of commands per second across several machines, with both Kafka and Pulsar
compiled into the same binary and `MQ_KIND` choosing one at startup.

Nothing here is a framework: `pgx`, one broker seam, and the standard library. The
packages under `internal/` are the service.

## The topics

| Topic          | Direction | Contents                                     |
| -------------- | --------- | -------------------------------------------- |
| `fx.orders`    | consumes  | `PLACE_ORDER`, `CLOSE_ORDER`, `FORCE_CLOSE`  |
| `fx.accounts`  | consumes  | `CREATE_ACCOUNT`, `UPDATE_BALANCE`, `DELETE_ACCOUNT` |
| `fx.quotes`    | consumes  | price batches: `bid`/`ask` per symbol        |
| `fx.trades`    | produces  | one status event per command, OK or refused  |
| `<topic>.dlq`  | produces  | messages we cannot parse or do not recognize |

Order, close and account creation use caller-supplied row IDs for idempotency.
A balance delta has no natural row of its own: its `command_id` keys a private
`balance_movements` receipt, committed alongside the account update. A duplicate
returns the original post-state instead of moving money twice. Money is a decimal
string with exactly 10 decimals on the wire and `numeric(38,10)` in Postgres, never a
float.

## Four rules the code insists on

- **At-least-once, and the ids absorb the duplicates.** Offsets commit after the
  transaction commits, so a crash replays the batch and replays answer from the stored
  row (`docs/adr/fxts_trading/0001`).
- **Postgres is the serialization point, not the partitioner.** Quota, "this order is
  OPEN" and "this position has not been closed" are decided in SQL after the row lock
  is held, and the process holds no account state that could pre-empt them
  (`docs/adr/fxts_trading/0002`, `docs/adr/fxts_trading/0010`).
- **A batch is an optimization, never a semantic.** It reads the rows it is about to
  write before it writes any of them, commits what it can and answers the rest per
  item; only what it cannot diagnose rolls back and drains one command at a time in
  arrival order (`docs/adr/fxts_trading/0003`, `docs/adr/fxts_trading/0010`).
- **Quotes are broadcast, commands are partitioned.** Every instance sees every price,
  because a close must be priced from a price this process saw; command topics have six
  partitions keyed by `account_id` (`docs/adr/fxts_trading/0004`).

## Where to read next

| Question | Where the answer is |
| ----------------------------------------------- | --------------------- |
| What do the words mean here — balance, quota, margin? | `GLOSSARY.md`, including the words the wire defines |
| What is the shape of the system, and why that shape? | `docs/fxts_trading/ARCHITECTURE.md` |
| What is on the wire, including every status and error code? | `docs/fxts_common/MESSAGES.md` |
| What is in the database, and what does an invariant check look like? | `docs/fxts_trading/DATABASE.md` |
| How do I deploy it against a Postgres and a broker I already run? | `docs/fxts_trading/DEPLOY.md` |
| What may be read from outside this service, and by whom? | `docs/fxts_trading/DATABASE.md`, "What other services read" |
| Why was a decision made this way? | `docs/adr/fxts_trading/0001…0017` |
| How do I measure it, and what can a laptop prove? | `docs/fxts_trading/MEASUREMENT.md` |
| What is deliberately missing? | `docs/fxts_trading/ARCHITECTURE.md`, "What is deliberately not here" |

## Layout

```
cmd/tradingd/       entrypoint: config, database, broker choice, engines, shutdown
cmd/loadgen/        fixed-rate generator + fx.trades percentiles, or -quotes-only for prices alone
internal/exec/      the batch engine: validate, price, apply, drain, publish, ack
internal/repo/      Postgres: pool, schema.sql, batch applies, one-at-a-time apply
internal/model/     the apply seam — the database-side vocabulary over the wire's types
internal/metrics/   what a batch looked like and why commands were refused
internal/config/    environment reading; nothing guessable has a default
scripts/            readonly-role.sql, measure.sh
```

The prose and the decisions are not here: `docs/fxts_trading/` and
`docs/adr/fxts_trading/` live at the repository root, as they do for every service.

The pieces three services had each written once live in
`github.com/kurotail/fxts/backend/fxts_common` and are imported rather than forked: `wire` for the
message contract, `broker` with its `kafka` and `pulsar` implementations for the
transport seam, `quote` for the price snapshot every worker reads, `logger`, `debug`
for `/healthz`, `/readyz`, `/metrics` and `/debug/pprof`, and `config`, `env`,
`metrics` and `pguuid` alongside them — eleven packages, which is what this service
imports and no more:

```bash
grep -rh 'github.com/kurotail/fxts/backend/fxts_common/' --include='*.go' . \
  | grep -o 'github.com/kurotail/fxts/backend/fxts_common/[a-z/]*' | sort -u
```

`httpx` is not in that list, and it is no longer in the module either: a package no
service imported was deleted rather than kept as available surface
(`docs/adr/fxts_common/0010`). It could not have had an importer here — `tradingd`
serves the operational port and nothing else, so no request body reaches this
service to decode. What stays here is the service: batching, the guards, the SQL,
and the dead-letter path.

## Run it

The stack runs on podman, and config reads the process environment and nothing else —
the shared convention `fxts_common/config` implements, so an exported variable beats a
`.env` file and a partial `.env` cannot silently win.

```bash
podman compose --profile kafka up -d      # postgres + redpanda + topics
cp .env.example .env
set -a; . ./.env; set +a                  # podman reads .env itself; the Go process does not
go run ./cmd/tradingd
```

Without `MQ_KIND`, the broker endpoints or `DATABASE_URL`, the process exits at startup
rather than guessing. For Pulsar: `podman compose --profile pulsar up -d` and
`MQ_KIND=pulsar` with `PULSAR_URL=pulsar://127.0.0.1:6650` and
`PULSAR_ADMIN_URL=http://127.0.0.1:8082` — the admin endpoint is what the startup gate
asks whether the topics exist, and nothing creates them (`docs/adr/fxts_common/0003`).
One broker profile at a time. Then drive it:

```bash
go run ./cmd/loadgen -rate 200 -duration 20s -accounts 100
```

which prints the rate it actually published, round-trip percentiles from publish to
`fx.trades`, the rejection breakdown by code, and how much of what it sent was
answered. It only emits well-formed commands, so the dead-letter path has to be
exercised by hand: `docs/fxts_trading/DEPLOY.md`, "Verifying a deployment", has the three `rpk`
commands that do it.

A stack someone is trading by hand wants the prices without the load, which is
`-quotes-only`: one quote batch every 200 ms and nothing else — no accounts seeded, no
commands published, no `fx.trades` subscription. Trading refuses a quote older than
`QUOTE_MAX_AGE`, so a feed has to keep running while anyone trades;
`deploy/local/compose.yaml` starts one as its optional `quotes` service.

For a measurement rather than a drive, `scripts/measure.sh` resets the broker and the
database first and checks the ledger afterwards. It is destructive, and
`docs/fxts_trading/MEASUREMENT.md` explains why a measurement has to start from an empty state.

The same binary against infrastructure you already run — a Postgres server, an existing
Kafka or Pulsar cluster — needs no code change and no compose file. `docs/fxts_trading/DEPLOY.md`
is the checklist: what the database role must be able to do, which topics exist at which
partition counts, why `INSTANCE_ID` has to be unique, and what to verify afterwards.

On `DEBUG_PORT` (8081 by default, `8090` for local runs — see `docs/fxts_trading/MEASUREMENT.md`):

| Path             | What                                   |
| ---------------- | -------------------------------------- |
| `/healthz`       | liveness: 200 whenever the process is running (`docs/adr/fxts_common/0006`) |
| `/readyz`        | 200 once the database, the schema and the broker clients are up; 503 while starting |
| `/metrics`       | Prometheus: batch size, tx duration, rejections by code, queue depth, pool state |
| `/debug/pprof/`  | CPU and heap profiles                  |

## Tests

```bash
go test ./...                 # unit: engine against a fake Applier, money, quote cache
INTEGRATION=1 go test ./...   # needs the compose stack: real Postgres + broker
```

The unit tests cover what a fake can decide: batch splitting, the drain path,
idempotent replay, quote staleness, per-account ordering — and that nothing the engine
remembers decides an order, since it remembers no accounts at all. The integration
tests cover what only Postgres can decide: two workers racing the same account, a close
that lands twice, a batch that commits the orders it can fund and refuses the rest, and
the invariant `quota == balance − Σ(open margins)`. Refusals are proved there rather than
by a load generator, because a run with money to spare never reaches them. The run that
does is the last one below.

## What a laptop can prove

Correctness, not latency. Runs against a clean state with `scripts/measure.sh` — 200/s
and 500/s at 100 accounts, 2 000/s offered at 1 000 accounts, 20s windows — answer 100%
`OK`, with orders plus closes equal to the commands published, the quota invariant and
close-uniqueness violations at zero, consumer lag back to zero, and no rollback, drain,
infra retry, produce failure or dead letter anywhere. The ledger is the oracle and it
agreed every time.

The run that actually exercises the quota guard funds those 1 000 accounts with 25
instead of a million (`scripts/measure.sh quota 2000 1000 8 12 25`). Nearly every
command is then a refusal, and the service answers all of them: 100% answered,
`INSUFFICIENT_QUOTA` and `ORDER_NOT_OPEN` by code, zero rollbacks, zero drain items, lag
back to zero. Before this change, the same workload answered 36% of what it was given and
spent 12 549 commands outside batching — because a refusal used to roll the batch back and
drain it, item by item, refusing 8 675 of them for a price that had gone stale while the
commands waited in the backlog (`docs/adr/fxts_trading/0010`, `docs/fxts_trading/MEASUREMENT.md`).

Latency is a range on this machine, not a number: sweeps of identical configuration, an
hour apart, gave p99 13.4ms and 39.9ms at 200/s and 29.2ms and 216.5ms at 500/s, while
both spent the same ~2.6s of a 20s window inside transactions. Rootless podman proxies
host-to-container TCP through `pasta`, in user space, and the desktop is on the other end
of it. The service's own counters bound its work at 8.5–21ms mean at 200/s; the extra
round trip is not the service.

2 000 commands per second — the SLO's rate — cannot be offered here at all: the generator
publishes at most ~1.5k/s with the service stopped. So the p99 ≤ 50ms at 2 000 cmd/s
target is a load-platform measurement. `docs/fxts_trading/MEASUREMENT.md` has the protocol, all three
recorded sweeps, the quota-exhausted pair, the service-side counters behind them, and the
ceiling experiment.
