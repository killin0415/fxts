# Measurement

What this machine can prove about the service, what it cannot, and how to get a number
worth reading. Broker, database and generator all run in containers here, so a
measurement on a laptop measures podman's network path and whatever else the laptop was
doing as much as it measures the service. That is why the SLO — p99 ≤ 50ms at 2 000
commands per second — is a load-platform number, and what a laptop proves instead is the
**ledger**.

For deterministic A1/A2 **input only**, see [the B04 replay planner](REPLAY_PLAN.md).
The smoke timings below stop at a trade observer, not at an agreed Notification endpoint.

## Running one

```bash
backend/fxts_trading/scripts/measure.sh                       # the sweep below, 20s per rate
DURATION=3s backend/fxts_trading/scripts/measure.sh quick 200 20 4 4
# one run: name rate accounts symbols workers
backend/fxts_trading/scripts/measure.sh quota 2000 1000 8 12 25
# the last argument is the seeded balance
OUTDIR=/tmp/sweep-a backend/fxts_trading/scripts/measure.sh   # keep a sweep's evidence
# instead of overwriting the previous one
```

It is destructive by design: it kills every `tradingd`, deletes every topic, recreates
them at the partition counts `compose.yaml` contracts, truncates the trading tables,
then runs the generator and checks the ledger afterwards. Before measuring anything it
refuses to proceed unless `/readyz` answers, the consumer group has exactly one member,
and lag is zero — and it snapshots `/metrics` before and after each window, so the
numbers below are deltas over the run rather than totals from a series that predates it.

The counter names in the recorded runs below are written as `fxts_trading_*`
(`docs/adr/fxts_trading/0015`). The runs themselves were recorded before that rename, so the raw
snapshots in `$OUTDIR` from those sweeps carry the shorter names: the numbers are the
same, only the names in them moved.

Every run leaves its raw evidence in `$OUTDIR`: `lg-<name>.log` (the generator's own
report), `m-<name>-{before,after}.txt` (the metric snapshots), `delta-<name>.txt` (the
difference between those two snapshots, one metric per line), `check-<name>.txt` (the
ledger queries), `lag-<name>.txt`, `group-<name>.txt`, `warn-<name>.txt` (how many
`WARN` lines the instance logged during the window) and `tradingd-run.log` (the
instance's own output for the whole run). A sweep
overwrites the previous one, so give a sweep its own `OUTDIR` if you want to compare two.

The same reset by hand:

```bash
podman exec fxts-trading-redpanda rpk topic delete fx.orders fx.accounts fx.quotes fx.trades \
  fx.orders.dlq fx.accounts.dlq fx.quotes.dlq
podman compose --profile kafka up -d topics          # recreate at the contracted partitions
podman exec fxts-trading-postgres psql -U fxts -d fxts_trading -c 'truncate accounts cascade'
```

Auto topic creation is disabled by that same `topics` one-shot, because a topic created
by a client instead of the one-shot silently has one partition, which caps throughput
and puts every account on one worker. `compose.yaml` warns when an existing topic is at
the wrong partition count.

## Traps specific to this machine

Every one of these has produced a number that looked like a result:

- **One instance.** A second member of the same consumer group takes half the
  partitions, so whichever one you scrape is doing half the work — and an instance left
  running by an earlier run holds the port, so the new one dies on `bind: address
  already in use` while the survivor stops consuming after its topics were deleted.
  `pgrep -x tradingd`, not `pgrep -f`: the `-f` variant matches the shell whose command
  line contains the binary path, which is the measurement itself.
- **Empty topics.** An `fx.trades` still carrying an earlier run's answers makes this
  run's answers arrive late; a command topic carrying an earlier backlog gets consumed
  as `STALE_COMMAND`.
- **`127.0.0.1`, not `localhost`.** `HOST=0.0.0.0`, so an IPv6-first curl is a
  connection failure against a service that is up.
- **`status` is uppercase.** `where status = 'open'` reports zero open orders for every
  account, which reads like a clean run.
- **Ports.** `DEBUG_PORT=8090` for local runs: 8081 collides with a leftover binary and 8080
  is an unrelated SSH tunnel.
- **`rpk group describe` rejects `-m` together with `-t`.** Ask for members and lag in
  two calls; the summary line carries both fields either way.
- **Nothing else on the machine.** Two sweeps of identical configuration, an hour
  apart, differed 3× at 200/s and 7× at 500/s. See "Latency is not one number".

## The generator

```bash
go run ./cmd/loadgen -rate 200 -duration 20s -accounts 100 -symbols 8 -close-ratio 0.5 -workers 4
```

| Flag | Default | What it changes in a measurement |
| --- | --- | --- |
| `-rate` | 2000 | Commands per second issued. The report prints the rate actually published, which is not always this. |
| `-duration` | 30s | The measured window. Seeding happens before it and is not timed. |
| `-accounts` | 1000 | `CREATE_ACCOUNT` commands before the window. 100 makes a hot-account test; 1 000 spreads the same rate over more accounts and more partitions. |
| `-symbols` | 8 | Quoted and traded symbols, capped at the eight real currency pairs, and the run says so when it caps. |
| `-close-ratio` | 0.5 | Fraction of commands that close an existing order; the rest place one. |
| `-warmup` | 2s | Pause after seeding, so the first measured command is not racing account creation. |
| `-workers` | 4 | Publish workers. |
| `-balance` | 1000000 | The balance every seeded account starts with. This is the flag that decides whether the quota guard is exercised at all: an order's margin is `amount × price / 10` and the generator's amounts are 1–50 at prices near 1–3, so a margin is never more than ~15 and a million never runs out. 25 makes most orders a refusal. |

Each worker owns a shard of accounts — `account_id` hashed to a worker — so a
`CLOSE_ORDER` never leaves before the `PLACE_ORDER` it names. A generator that reorders
its own workload measures its own queue, not the service.

Publishing runs from the worker pool rather than from the clock, because a tick that
waits for the broker to acknowledge costs a round trip and silently lowers the rate. The
report separates *published* from *timed*: seeded account creations are published but not
timed, so "answered" cannot exceed 100% by counting work the window never issued. Then
it prints round-trip percentiles from publish to `fx.trades`, the breakdown by status,
and how much of what it sent was answered.

## What held, in every run

Recorded 2026-11-23 with the protocol above: one instance, `PORT=8090` (`DEBUG_PORT` today, `docs/adr/fxts_trading/0016`),
`DB_MAX_CONNS=16`, `redpanda --smp=1`, Kafka, 20s windows, close ratio 0.5. Six runs,
two sweeps, all at the default balance. In all six:

| Held                                                     | Result |
| -------------------------------------------------------- | ------ |
| Commands answered, of what was published                 | 100%, all `OK`; zero `REJECTED`, zero `FAILED`, zero unanswered |
| Orders + closes vs commands published inside the window  | exact, with the seeded account creations as the difference |
| `quota <> balance − Σ(margin WHERE status='OPEN')`       | 0 rows — the invariant in `docs/fxts_trading/DATABASE.md` |
| `closes` carrying one `order_id` twice                   | 0 — a position cannot close twice |
| A `closes` row whose `account_id` is not its order's     | 0 — money is never credited to the wrong account |
| `orders.margin <= 0`                                     | 0 |
| Consumer group lag five seconds after the window         | 0, one member |
| `fxts_trading_batch_rollbacks_total`, `fxts_trading_drain_items_total`, `fxts_trading_infra_retries_total`, `fxts_trading_infra_failures_total`, `fxts_trading_produce_failures_total`, `fxts_trading_dlq_published_total` | delta 0 |
| `WARN` lines in the instance's log                       | 0 |
| `fxts_trading_db_acquire_waits_total`                            | delta 1 — 16 connections were never the limit |

That is the part a laptop can carry: correctness under load, with the ledger as the
oracle. None of the failure paths fired, which is exactly why the failure taxonomy is
proved by the integration tests against a real database
(`internal/repo/*_integration_test.go`) — two workers racing one account, a close that
lands twice, a batch that commits the orders it can fund and answers the rest — and not
by a load generator, which never reaches them while it is winning.

One caveat about that row of zeroes: at the default balance no run can reach the quota
guard, because no laptop rate spends a million in 20s at margins under 15. The run that
does is below.

## The run that runs out of money

`-balance 25` funds 1 000 accounts with enough for three orders each, so most of a
2 000/s workload is a refusal. This is the only measurement that exercises the quota
guard, and it is the one ADR-0010 changed. Same machine, same protocol, two binaries —
the service as it was (`master`) and as it is now — recorded minutes apart on
2026-11-24, each from an empty broker and an empty ledger. Evidence: `/tmp/opencode/qb3`
and `/tmp/opencode/qa3`. The event-level row is read from the topic itself, not from a
counter: `/tmp/opencode/trades-before.jsonl` is every event the old run produced, and
`/tmp/opencode/trades-after.jsonl` every event the new run produced one run earlier, in
`/tmp/opencode/qa2` (which published 31 896).

| | `master`: cache + rollback + drain | now: validate inside the batch |
| --- | --- | --- |
| Published / achieved | 29 920 / 1 446 cmd/s | 33 318 / 1 616 cmd/s |
| Answered | 36.1% — OK 9 823, REJECTED 985, **19 112 unanswered** | **100.0%** — OK 27 789, REJECTED 5 529, unanswered 0 |
| Refusals counted by the service | `INSUFFICIENT_QUOTA` 832, `ORDER_NOT_OPEN` 3 153, `QUOTE_STALE` 7 174 — sampled while 19 112 commands were still being answered | `INSUFFICIENT_QUOTA` 3 268, `ORDER_NOT_OPEN` 2 261, `QUOTE_STALE` 0 — the same integers the generator saw |
| Refusals the generator saw | 684 + 301 — the rest were answered after it had stopped listening | 3 268 + 2 261 — every one, under the same codes and the same counts as the service's counters |
| Answers on `fx.trades` | 25 488 events for 29 920 commands, 25 488 distinct `command_id`s: 4 432 commands were answered late or not at all, none twice | 31 896 events for 31 896 published commands, 31 896 distinct `command_id`s — exactly one answer per command |
| `fxts_trading_batch_rollbacks_total` | 210 | 0 |
| `fxts_trading_drain_items_total` | 12 549 | 0 |
| Round trip p50 / p99 | 7 305 ms / 15 677 ms | 1 258 ms / 2 126 ms |
| Lag 5s after the window | 8 283 | 0 |
| `WARN` lines | 256 | 0 |
| Ledger | 6 252 orders (2 702 open), 3 550 closes, 0 invariant violations, 0 double closes | 15 163 orders (3 537 open), 11 626 closes, 0 violations, 0 double closes |

Read the second row, not the percentiles. Under the old code a refusal was a rolled-back
batch, and a rolled-back batch became one transaction per item: 12 549 commands resolved
outside batching, and 19 112 of the 29 920 published still unanswered when the report
ended. The `QUOTE_STALE` count is the tell. `QUOTE_MAX_AGE` is one second, and commands
were waiting seven to fifteen; a price that was fresh when the message arrived was old by
the time the service reached the command, so 8 675 of the answers on the topic refused for
a reason the backlog created — 7 174 of them counted by the time the counters were read. The refusals were not merely slow — they changed what other commands were told.

Now the same workload answers every command it accepts, in the same time the healthy
2 000/s run takes — p99 2 126ms here against 1 969ms at the default balance, in the sweep
below — with no rollback and no drain. The `INSUFFICIENT_QUOTA` answers come from the
guarded `UPDATE` inside a transaction that committed (`docs/adr/fxts_trading/0010`), and the numbers
that stayed at zero are the point: a business refusal costs the service nothing it did
not already spend on an accepted order.

The reconciliation that makes both rows trustworthy: on the new side, 15 163 orders +
11 626 closes = 26 789, plus the 1 000 seeded creations = 27 789, which is the `OK` count
to the unit. On the old side, 6 252 + 3 550 = 9 802, plus 1 000 = 10 802 commands the
service counted as accepted — and the generator saw only 9 823 of them, 979 answers still
on their way when it stopped listening.

### What the rejection counters count

`fxts_trading_rejections_total` counts answers, not attempts, as of 2026-11-24. A close is
priced at validation, again inside the transaction, and a third time if the batch is
drained; the freshness check used to increment the counter at every lookup that failed,
so one refused command was reported as two or three. `internal/exec/engine.go` now
counts where the `fx.trades` event is built, and
`TestARefusedCommandIsCountedOnce` asserts that the counter's delta equals the number of
rejected events published.

This is why the two runs above can be reconciled at all: on the new side the counter for
each code and the generator's tally for the same code are the same integer. It also
corrects a claim this document made earlier. The old run used to be described as
producing 31 969 answers for 30 366 commands, "at least 1 603 answered twice from
redelivery" — that number was the sum of counters, and the counters were double
counting quote refusals. Re-measured with the fixed counters and the topic read
directly, the old service produced **fewer** answers than commands (25 488 events for
29 920 commands, every id distinct): its failure was that commands went unanswered, not
that they were answered twice.

## The two sweeps

Sweep A and sweep B, on 2026-11-23 about an hour apart, identical configuration. Round
trip is the generator's publish-to-`fx.trades` measurement.

| Sweep | Offered                        | Achieved | Round trip p50 / p99 / max            | Ledger after the run                     |
| ----- | ------------------------------ | -------- | ------------------------------------- | ---------------------------------------- |
| A | 200/s, 100 acc, 4 workers      | 200/s    | 8.06 ms / 13.40 ms / 22.17 ms         | 100 accounts, 2 240 orders (481 open), 1 759 closes |
| A | 500/s, 100 acc, 4 workers      | 500/s    | 15.49 ms / 29.24 ms / 37.29 ms        | 100 accounts, 5 413 orders (827 open), 4 586 closes |
| A | 2 000/s, 1 000 acc, 12 workers | 1 157/s  | 856.74 ms / 1 466.12 ms / 1 506.27 ms | 1 000 accounts, 13 427 orders (3 720 open), 9 707 closes |
| B | 200/s, 100 acc, 4 workers      | 200/s    | 21.59 ms / 39.90 ms / 46.00 ms        | 100 accounts, 2 250 orders (501 open), 1 749 closes |
| B | 500/s, 100 acc, 4 workers      | 500/s    | 91.61 ms / 216.51 ms / 242.44 ms      | 100 accounts, 5 384 orders (769 open), 4 615 closes |
| B | 2 000/s, 1 000 acc, 12 workers | 1 552/s  | 1 156.01 ms / 2 032.16 ms / 2 110.78 ms | 1 000 accounts, 17 772 orders (4 513 open), 13 259 closes |

The reconciliation that makes each row trustworthy: 2 240 + 1 759 = 3 999 (+100 seeded),
5 413 + 4 586 = 9 999 (+100), 13 427 + 9 707 = 23 134 (+1 000); 2 250 + 1 749 = 3 999
(+100), 5 384 + 4 615 = 9 999 (+100), 17 772 + 13 259 = 31 031 (+1 000).

Sweep A's 2 000/s run predates one generator fix: `-symbols 20` then cycled eight real
currency pairs, so a quote batch carried the same symbol twice and the cache discarded
the second entry as not newer — `fxts_trading_quote_discarded_total` moved by 1 440 in that run
and nowhere else. The generator now caps `-symbols` at the pairs that exist and says so;
a run cannot ask for prices nobody can check.

### A third sweep, and what the batching change cost

Sweep C, 2026-11-24, is two full sweeps run minutes apart on the same machine: one
against the service as it was, one against the service after ADR-0010 moved quota into
the batch. Default balance, so no order in any of these rows is a refusal.

| Sweep | Offered | Achieved | Round trip p50 / p99 / max | Database time in the window | Ledger after the run |
| ----- | ------- | -------- | -------------------------- | --------------------------- | -------------------- |
| C before | 200/s, 100 acc, 4 workers | 200/s | 22.17 ms / 40.09 ms / 48.33 ms | 7.7 s | 100 accounts, 2 233 orders (467 open), 1 766 closes |
| C after | 200/s, 100 acc, 4 workers | 200/s | 24.12 ms / 44.65 ms / 49.54 ms | 7.8 s | 100 accounts, 2 252 orders (505 open), 1 747 closes |
| C before | 500/s, 100 acc, 4 workers | 500/s | 119.11 ms / 246.65 ms / 271.79 ms | 2.6 s | 100 accounts, 5 384 orders (769 open), 4 615 closes |
| C after | 500/s, 100 acc, 4 workers | 500/s | 110.69 ms / 222.77 ms / 256.55 ms | 2.5 s | 100 accounts, 5 345 orders (691 open), 4 654 closes |
| C before | 2 000/s, 1 000 acc, 12 workers | 1 585/s | 1 188.87 ms / 2 053.17 ms / 2 159.13 ms | 6.7 s | 1 000 accounts, 18 125 orders (4 544 open), 13 581 closes |
| C after | 2 000/s, 1 000 acc, 12 workers | 1 577/s | 1 151.17 ms / 1 968.85 ms / 2 058.35 ms | 7.2 s | 1 000 accounts, 18 072 orders (4 604 open), 13 468 closes |

Reconciliation again exact: 2 233 + 1 766 = 3 999 (+100), 5 384 + 4 615 = 9 999 (+100),
18 125 + 13 581 = 31 706 (+1 000); 2 252 + 1 747 = 3 999, 5 345 + 4 654 = 9 999,
18 072 + 13 468 = 31 540 (+1 000). Zero rollbacks, zero drain items and zero `WARN`
lines on both sides of every row.

The claim this sweep exists to test is that deciding quota in SQL, instead of in a cache,
costs the accepted path nothing: an order that succeeds already pays for the locked
account read. Database time per window moved by less than the spread between sweeps A
and B, and mean transaction time by 4.55→4.94 ms, 10.85→10.40 ms and 10.30→11.14 ms.
Given this machine's 3–7× latency spread that is not a measurement of a few percent; it
is a measurement of no change. What it did change is the next section.

## What the service was doing

The same six runs, read from the service's own counters rather than the generator's:

| | A 200/s | B 200/s | A 500/s | B 500/s | A 2 000/s | B 2 000/s |
| --- | --- | --- | --- | --- | --- | --- |
| Batches, mean size | 1 995 × 2.0 | 939 × 4.4 | 877 × 11.5 | 147 × 68.7 | 245 × 98.5 | 322 × 99.5 |
| Age at flush | 5.40 ms | 5.51 ms | 5.44 ms | 5.10 ms | 0.15 ms | 0.14 ms |
| Transactions | 2 962 | 1 728 | 1 746 | 292 | 479 | 633 |
| Mean transaction | 1.25 ms | 4.26 ms | 1.50 ms | 8.64 ms | 4.09 ms | 11.18 ms |
| Database time in the 20s window | 3.7 s | 7.4 s | 2.6 s | 2.5 s | 2.0 s | 7.1 s |
| Database work per command | 0.90 ms | 1.80 ms | 0.26 ms | 0.25 ms | 0.08 ms | 0.29 ms |
| `fxts_trading_command_latency_seconds`, mean | 8.46 ms | 21.08 ms | 15.61 ms | 94.16 ms | 816.65 ms | 1 140.65 ms |

The engine behaved as designed at every rate. At 200/s and 500/s a flush is triggered by
`BATCH_MAX_AGE`, so a batch waits its 5ms — the deliberate latency cost of batching, and
at 200/s it holds about two commands. At 2 000/s offered it fills `BATCH_MAX_MSGS`
instead and flushes on size, so ~99 commands share one transaction and one database
round trip, which is why database work per command falls by an order of magnitude
between 200/s and 2 000/s offered.

## Latency is not one number here

At 500/s, both sweeps spent ~2.6s of the 20s window inside transactions and ~0.25ms of
database work per command — and the round trip was 29.24ms versus 216.51ms. A 7× spread
with identical database work cannot be the database. It is the path around it: rootless
podman proxies host-to-container TCP through `pasta`, in user space, and both the
generator and the service cross that path twice per command, on a machine with a browser
open on the other side.

So a laptop latency number is a range, and the honest version of it is this: on this
machine the p99 at 200/s has been 13.4ms and 39.9ms, and at 500/s 29.2ms and 216.5ms,
under the same configuration, minutes apart. It says the service is not the bottleneck at
those rates — the counters above bound the service's own work at 8.46ms and 21.08ms mean
at 200/s — and it says nothing reliable about a p99. That is the reason the SLO is not
measured here.

Two columns now split the part of that round trip this process can see, per command rather
than per histogram:

```sql
SELECT avg(recv_at - created_at) / 1e6 AS queue_ms,
       avg(commit_at - recv_at) / 1e6  AS commit_ms
  FROM orders
 WHERE recv_at IS NOT NULL AND commit_at IS NOT NULL;
```

`recv_at - created_at` is what a command waited before this process read it — the hop from
producer to broker to worker. `commit_at - recv_at` is what the transaction took to become
durable, including the flush window it waited in. Both are this process's clock
(`docs/adr/fxts_trading/0018`), so what they leave unaccounted for is the generator's side of
the path: the `pasta` hop above, and the publish ack. Rows with either column NULL are
excluded by the `WHERE` rather than averaged as zero — a missing measurement is not a fast
command.

## Why the 2 000/s rows say nothing about latency

- **Inside the service** it was healthy at that rate in both sweeps: batches
  size-triggered, no rollback, no drain, no retry, no produce failure, every command
  answered, lag back to zero. The round trip in those rows is not service work.
- **The publish path, with the service stopped.** This generator tops out near 1.5k
  publishes/s whatever it tries: 1 567/s and 1 461/s with redpanda on one core an hour
  apart, 1 595/s on four cores, 1 588/s with 24 publish workers, 1 606/s with 48. Neither
  the broker's core count nor the generator's worker count moves it.

So 2 000 commands per second cannot be offered here at all. Everything above the ceiling
queues in the generator before it reaches the broker — which is why the report prints the
achieved rate, and why the round trip in those rows is ~1s of queue rather than ~1s of
service.

## The same runs against Pulsar

Everything above runs on Redpanda. The Pulsar path was measured on 2026-11-24 with the
same database, the same generator and the same build, against a Pulsar 4.0.4 standalone,
with topics exactly as `docs/fxts_trading/DEPLOY.md` prescribes — `fx.orders`, `fx.accounts` and
`fx.trades` partitioned at 6, quotes and the dead-letter topics partitioned at 1, and
namespace auto-creation disabled.

| Broker | Offered | Round trip p50 / p95 / p99 / max | Ledger after the run |
| --- | --- | --- | --- |
| Redpanda | 400/s, 100 acc, 4 workers | 43.74 / 75.24 / 82.74 / 95.13 ms | 100 acc, 2 660 orders (521 open), 2 139 closes |
| Pulsar, one instance | 400/s, 100 acc, 4 workers | 60.86 / 88.24 / 99.11 / 109.78 ms | 100 acc, 2 689 orders (579 open), 2 110 closes |
| Pulsar, two instances | 400/s, 100 acc, 4 workers | 28.37 / 46.34 / 54.41 / 62.77 ms | 100 acc, 2 668 orders (537 open), 2 131 closes |
| Redpanda, sweep C after | 500/s, 100 acc, 4 workers | 110.69 / — / 222.77 / 256.55 ms | 100 acc, 5 345 orders (691 open), 4 654 closes |
| Pulsar, one instance | 500/s, 100 acc, 4 workers | 129.01 / 203.99 / 226.20 / 254.08 ms | 100 acc, 5 390 orders (781 open), 4 609 closes |

Reconciliation exact on every Pulsar row: 2 689 + 2 110 = 4 799 (+100), 2 668 + 2 131 =
4 799 (+100), 5 390 + 4 609 = 9 999 (+100). Every command answered, zero batch rollbacks,
zero drain items, zero produce failures, `msgBacklog` 0 on every partition afterwards, and
zero rows from the invariant query, the double-close query and the wrong-account query.
The only `WARN` line in any Pulsar run is the deliberate dead-letter demo.

Read from the service's own counters, the batching behaved the same on both brokers:

| | Redpanda 400/s | Pulsar 400/s | Pulsar 500/s | Pulsar 400/s, 2 instances |
| --- | --- | --- | --- | --- |
| Batches, mean size | 218 × 22.5 | 271 × 18.1 | 192 × 52.6 | 729 × 3.5 and 759 × 3.1 |
| Age at flush | 5.42 ms | 5.49 ms | 5.53 ms | 5.54 ms and 5.55 ms |
| Transactions, mean | 433 × 6.04 ms | 534 × 5.59 ms | 377 × 9.02 ms | 1 221 × 3.32 and 1 209 × 3.42 ms |
| `fxts_trading_command_latency_seconds`, mean | 42.68 ms | 41.38 ms | 82.50 ms | 21.83 ms and 21.53 ms |
| Database work per command | 0.53 ms | 0.61 ms | 0.34 ms | 1.58 ms and 1.77 ms |

The two-instance row is `docs/fxts_trading/DEPLOY.md`'s scaling claim measured: one offered load of
400/s split 2 560 / 2 339 commands between the two processes, each holding all eight quote
symbols, and the round trip fell by more than half. The ledger noticed nothing: no double
close, no close on another account's order, no quota drift.

Which broker is faster on this laptop is not knowable from these rows, for the reason the
latency section above gives — 82.74ms and 99.11ms p99 are the same configuration minutes
apart, and both are above the 50ms target while the service's own mean work is 41–43ms.
What is knowable is that the Pulsar path answers everything, reconciles exactly, and costs
the database the same fractions of a millisecond per command.

## On the load platform

What a laptop can carry is that the ledger is exact and every command is answered at
200/s and 500/s, with the service's own work bounded at a few milliseconds. The
p99 ≤ 50ms at 2 000/s target has to be measured somewhere the publish path is not
user-space NAT.

If a single containerized database becomes the limit there, the levers are more
instances — up to one per partition of each command topic, since commands are keyed by
`account_id` and one account's work therefore stays with one instance — and
`DB_MAX_CONNS` and Postgres' own `max_connections` raised together as instances are added.
Five counters tell you which limit you hit:

| Counter | What it says |
| --- | --- |
| `fxts_trading_db_acquire_waits_total` | Workers queueing on the pool rather than on the broker |
| `fxts_trading_batch_rollbacks_total`, `fxts_trading_drain_items_total` | What the batch could not diagnose, turned into one-at-a-time applies. Since ADR-0010 a refusal is not a rollback, so anything above zero here is a race, an assertion that failed inside one transaction, or an account command — not an order that ran out of money |
| `fxts_trading_rejections_total{code=…}` | Refusals, named, one increment per answer published. This is where a quota-exhausted workload shows up, and it should move without the two counters above moving |
| `fxts_trading_batch_size`, `fxts_trading_batch_age_seconds` | Whether you are paying `BATCH_MAX_AGE` for work that never accumulated: small batches with high lag means workers are starved, not slow |
| `fxts_trading_tx_duration_seconds` | Database work per transaction, which is what more instances do not reduce |
| `fxts_trading_commit_stamps_failed_total` | Rows whose `commit_at` never landed, so `commit_at IS NULL` where a command did commit. Not a limit and not a money problem — those commands are durable and answered — but it is what tells a slow-commit query built on `orders.commit_at - recv_at` that it is reading a hole (`docs/adr/fxts_trading/0018`) |
