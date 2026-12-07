# Architecture

How the pieces fit, and why they are shaped that way. `GLOSSARY.md` at the repository root is the vocabulary,
`docs/adr/fxts_risk/` is the reasoning behind the decisions that could have gone otherwise, and
`docs/fxts_common/MESSAGES.md` is the wire contract this service reads rather than
redefines.

## The shape

```
                 fx.quotes ──► quote consumer ─┐
                                               │  quoteReqs (bounded, drop-oldest)
   trading's primary ──► read workers ─────────┤  scoped / full results
   (read-only role)                            │
                                               │  tradeReqs (bounded, blocks)
                 fx.trades ──► trade consumer ─┘
                                    ▲
                                    │ one Produce per pass
                 fx.orders ◄── risk.Engine ─── state.View ─── quote.Cache
```

One goroutine owns the account view, and that goroutine is the decision loop
(`docs/adr/fxts_risk/0001`). Every input arrives through a channel — quote batches, event
batches, snapshot results, a tick — so there is no lock around the view and no
possibility of a decision made against a half-applied batch. A wrong `FORCE_CLOSE`
cannot be un-said, so the model that removes the possibility is worth more than the
throughput a lock would buy.

**A quote tick** updates the cache and evaluates the accounts indexed under the
affected symbols, except accounts on hold for a trade refresh. The owner plans
closes for breached accounts, respecting existing claims, and publishes at most
one burst. It acknowledges the job after any required publish succeeds.
Quotes never cause a database read.

**A valid trade success** names an account to refresh. Trading commits before it
publishes, but an event describes its command, not the current account. A withdrawal
receipt delivered after a later deposit still reports the balance after the
withdrawal. Applying it to a startup snapshot could liquidate an account that is
already funded. Neither an event timestamp nor a new command ID orders the book.

The owner groups trade jobs and sends distinct affected IDs to a worker. The
worker reads their account rows and all their open orders from trading's **primary**
in one read-only, repeatable-read transaction. The owner installs that state,
evaluates it with current prices, and acknowledges the jobs only after the read
and any required close publish succeed. A duplicate wakes another read; it does
not add a position, reapply PnL, or restore an old balance. A refusal of this
engine's own close is different: its code updates the in-memory claim as
described under [The close plan](#the-close-plan).

**A full reconcile** reads the same two views at startup, periodically and on
loss of a consumer assignment. It repairs missed notifications, including a
best-effort status that trading never published. Partition ownership does not
determine which accounts the risk engine watches.

## Money

Everything is `shopspring/decimal`, and nothing is ever a float
(`docs/adr/fxts_common/0005`): the comparison that ends a position's life must
not depend on binary rounding. Division is `DivRound(used, 10)`, the precision the
money columns store, because an exact quotient of two decimals can be non-terminating
and a Level that cannot divide would otherwise be a Level nobody can compare.

```
Close price      BUY → ask,  SELL → bid            (trading's rule, not re-derived)
Unrealized PnL   (close − order quote) × amount, negated for a short
Equity           Balance + Σ Unrealized PnL
Used Margin      Σ margin of OPEN positions
Margin Level     Equity / Used Margin
Breach           Level ≤ STOPOUT_LEVEL, inclusive
```

Margin appears in Used Margin and nowhere in Equity: it sits in `quota`, not in
`balance`, so counting it in Equity as well would double-count the locked margin.
Positions are summed in `order_id` order so a logged Equity is reproducible by hand.

## The view

The view holds balances, open positions, a symbol-to-accounts index, and pending
close claims. A scoped read replaces the affected accounts' balances **and**
positions together. A missing account or open order cannot be re-created by an
old notification that names it. A soft-deleted trading row retains its `DELETED`
status; an old placement cannot put its closed order back. A claim survives a
refresh while its order is still open.

A valid trade success puts the affected account on hold: quotes still enter the
cache, but cannot trigger a close for that account before its authoritative
refresh. Unrelated accounts continue to take prices. The owner groups queued
work and runs at most one scoped read and one full reconcile at once. When reads
overlap, it protects affected accounts from an older result instead of choosing
whichever query finishes last. No event timestamp, command ID or broker offset
is used as a database revision. A position without a fresh quote is **Unpriced**;
a hold for a database read is a different reason to withhold a decision.

The cost is a transaction per group of trade notifications, in addition to full
reconciles, not a query per market tick. A lagging replica can return a state
from *before* the published command. Full and scoped reads check
`pg_catalog.pg_is_in_recovery()` inside their transaction and reject a standby.
For the
existing wire contract and the optional revision-based alternative, see
[the replay-fence design](../review/risk-replay-fence.md).

`quota = balance − Σ margin` is checked on every reconcile and reported as drift, never
used. Margin Level is Equity over Used Margin and quota is in neither, so a wrong quota
cannot liquidate anything — but a mismatch means trading's derived column disagrees with
its rows, which is trading's business to notice. It is logged at WARN, capped at twenty
accounts per reconcile, because a book that drifts everywhere is one cause rather than
ten thousand findings.

## Prices

`fx.quotes` is broadcast, so this service consumes it in its own per-instance group and
every instance sees every price (`docs/adr/fxts_risk/0004`). The cache is copy-on-write, so the
evaluation loop reads it without a lock while the consumer writes it.

Three rules, all copied from trading's quote handling so both services agree about what
a usable price is:

- **Last wins by timestamp, not by arrival.** A partition does not order a broadcast
  topic, so an older batch arriving later must not reopen a price that has moved.
- **A batch stamped more than five seconds ahead of this clock is discarded whole.** A
  producer with a broken clock must not pin a price: an unreplaceable quote is one that
  never moves, and every account holding that symbol would be decided against it for as
  long as the process runs. Inside the skew window a slightly-ahead batch is kept — a
  producer running a few hundred milliseconds fast is ordinary, and refusing it would
  leave the book Unpriced for a rounding error.
- **Age is checked on read, not on write.** A price older than `QUOTE_MAX_AGE` reports
  absent rather than old. Pricing a position against a price the market stopped
  reporting is how a risk engine liquidates against a market that no longer exists.

The quote queue is bounded and drops the oldest entry when full, because a superseded
price is worthless and the quote path must never block. The event queue is bounded too
but blocks rather than silently losing a refresh request: it is 256, a constant
rather than a knob, and the transport's own bound is set to the same number so the
pressure lands on the broker — as Kafka poll backpressure, as Pulsar receiver-queue flow
control — rather than in memory. Backpressure there shows up as consumer lag, which is
what `fxts_risk_consumer_lag` exists to show. On
Pulsar the same bound is the consumer's receiver queue, so the messages that cannot be
read stay on the broker and the metric reads the subscription's backlog from the admin
API — one meaning for the metric on both transports (docs/adr/fxts_risk/0006).

## The close plan

A breached account has every open position claimed in one burst, unordered. One
position closing changes the account's Equity and Used Margin, and the rest are still
under water by the same arithmetic; trading re-decides each order on its own terms
inside its close transaction, so asking for all of them is a burst rather than a guess
about the order they should close in. When an account is below the level, the order of
closing changes which position dies first, and no ordering is defensible.

Claims are per `order_id`, and one order can only ever be closed once:

| Situation | What happens |
| --------- | ------------ |
| Claimed, inside `CLOSE_PENDING_TTL` | left alone — that window is trading's answer arriving |
| TTL passed | the **same** `close_id` is tried again, with a fresh `command_id` and a fresh timestamp |
| `CLOSE_MAX_ATTEMPTS` reached | the claim goes cold for one more TTL, then is released so a fresh `close_id` asks again |
| Retriable refusal (`QUOTE_STALE`, `NO_QUOTE`, `INTERNAL`, `STALE_COMMAND`, `FUTURE_TIMESTAMP`) | the claim stays and its cooldown clears, so the next pass retries promptly |
| Permanent refusal (`ORDER_NOT_OPEN`, `ORDER_CONFLICT`, `ACCOUNT_NOT_FOUND`, `ACCOUNT_DELETED`) | the position leaves the view — trading knows something about that order this process does not |
| `VALIDATION` or `UNKNOWN_COMMAND` against this engine's own envelope, or a refusal carrying no code at all | the claim is held for one more TTL and marked exhausted: the same `close_id` would only earn the same answer, and dropping the position would leave the account unwatched |

`close_id` is what trading deduplicates on, so it survives a retry; `command_id` is what
it ages against `CMD_MAX_AGE`, so a fresh one per attempt is what stops a retry being
refused `STALE_COMMAND` before it is considered. `user_id` is the zero UUID: trading
requires the field to parse as a UUID and records nothing from it, because this service
has no idea who owns an account (`docs/adr/fxts_risk/0002`). The message also carries a `source`
header so a consumer of `fx.orders` can filter this service's commands without decoding
the payload.

Two refusal codes mean a clock disagrees rather than a market moved — `STALE_COMMAND`
and `FUTURE_TIMESTAMP`. Those log at ERROR naming both clocks and are counted under
`fxts_risk_close_clock_faults_total`, because a process running ahead of trading has
every close refused while nothing else on this dashboard looks broken.

## Reliability

- **A failed scoped read does not acknowledge the trade job.** Keep the named
  accounts on hold; do not use their last-known balance to liquidate them.
  Other accounts continue on quotes. Redelivery retries the read, and a failed
  required publish also leaves the job unacknowledged. The pending claim reuses
  its `close_id` so trading can recognize the same close even if the publisher
  did not receive confirmation of its first attempt.
- **A failed full reconcile leaves the book intact.** The next periodic reconcile
  retries; there is no bound on staleness during a prolonged database outage.
  A failed initial read is fatal, but a successful read with no accounts is a
  valid empty book ([ADR-0011](../adr/fxts_risk/0011-a-book-with-no-accounts-in-it-is-a-state-of-the-book-not-a-failed-read.md)).
- **Startup is a gate** (`docs/adr/fxts_risk/0005`): broker reachable, three topics existing,
  database answering, grants present, first snapshot read. On Pulsar the topics are
  asked of the admin API rather than found by subscribing, because a subscribe or a send
  would create the topic it is checking for (`docs/adr/fxts_risk/0009`). What the gate confirmed
  becomes the topic set every producer and consumer in the process is built with, so a
  name nobody created is refused locally rather than offered to a broker that would
  invent one. What the gate refused to start without is also reported: `/healthz` answers
  `ok` whenever the process is running, and `/readyz` answers `ok` once that gate has
  been passed and the book is being watched (`docs/adr/fxts_risk/0008`).
- **Shutdown stops emitting first.** A SIGTERM stops queueing closes before it stops the
  loop, so a process never liquidates accounts on its way out; a signal is an expected
  ending and exits zero, while a consumer or the debug server giving up exits non-zero.

## What it says out loud

The log is written at the rate of this process's decisions, not the market's. A pass
gets one INFO `risk.evaluate` line when it planned a close, failed to publish one, or saw
a count move — the accounts it could not decide, or the accounts below the level. The
first pass always writes one: that line is this process naming what it can decide, which
is the difference between a feed that arrived and one that did not. `SYNC_INTERVAL` then
buys a heartbeat line, so silence means a calm market rather than a stalled loop.

Applying quotes is deliberately not a reason. A feed delivers a batch per tick, so that
trigger would write a line at the market's rate: a service running against a feed at five
batches a second wrote one line per `SYNC_INTERVAL` once this was narrowed, and five a
second while it still counted quotes. The quotes are counters on `/metrics`, where they
can be alerted on.

`evaluated` is not compared either, and that is the subtler half. A quote pass evaluates
only eligible accounts its symbols could have moved; a full reconcile evaluates the eligible book.
Those two numbers alternate between two values with nothing decided differently, so
comparing them would write two summaries an interval about a book that had not moved.

The lines that are always written are the ones naming something to act on: a refusal, a
malformed batch, an exhausted close, a publish failure, a clock disagreement between this
process and trading. A breach is written once with its numbers rather than once per pass,
because an account below the level is a state and repeating it buries the number an
operator came to read.

## What it reports

Seventeen names, all `fxts_risk_`, on the family's one registry
(`docs/adr/fxts_common/0007`). A pass writes the gauges about itself; a 5s timer refreshes
cache size and age, queue depth, and consumer lag. The owner reports pending closes
and the size of the view; the metrics ticker does not read the book.

| Metric | What it answers |
| ------ | ------------- |
| `fxts_risk_accounts_cached` | accounts in the view — zero is an empty book, not a broken engine |
| `fxts_risk_accounts_evaluated` | accounts decided on the last pass |
| `fxts_risk_accounts_unpriced` | accounts held but not decided, for want of a fresh price |
| `fxts_risk_accounts_below_threshold` | accounts at or below `STOPOUT_LEVEL` on the last pass |
| `fxts_risk_quote_symbols` | symbols with a quote held, fresh or not |
| `fxts_risk_quote_age_seconds` | age of the oldest quote held — it climbs before any account becomes `Unpriced` |
| `fxts_risk_queue_depth` | quote batches waiting for a pass |
| `fxts_risk_consumer_lag` (`topic`) | records behind the high watermark |
| `fxts_risk_close_pending` | closes asked for and not yet answered |
| `fxts_risk_close_published_total` | FORCE_CLOSE commands published |
| `fxts_risk_close_refusals_total` (`code`) | refusals from trading, by `error_code` |
| `fxts_risk_close_clock_faults_total` | the subset of those that mean a clock disagrees |
| `fxts_risk_close_attempts_exhausted_total` | claims that used their attempts and will be re-decided under a fresh `close_id` |
| `fxts_risk_state_drift_total` | accounts whose quota did not match balance minus used margin at a reconcile |
| `fxts_risk_sync_failures_total` | failed synchronizations or close publishes; a successful empty read is not a failure |
| `fxts_risk_decode_failures_total` | messages the contract refused, skipped rather than applied |
| `fxts_risk_evaluate_duration_seconds` | one pass, including the publish it produces |

Three of them exist for the ways this service fails quietly, and each looks like a calm
market from outside: `accounts_unpriced` (a book nobody is pricing), `close_pending` held
flat with refusals at zero (trading is not answering), and a lagging `fx.trades` consumer
(ceases to hear about closes while the view keeps deciding from what it last knew). They
are gauges with help text rather than log lines so that an alert can read them
(`docs/adr/fxts_risk/0008` keeps them out of `/readyz` for the same reason).

## What this service shares, and what it keeps

`github.com/kurotail/fxts/backend/fxts_common` carries the plumbing three services had each written
once, and it is imported rather than forked: `wire` for the message contract, `broker`
with its `kafka` and `pulsar` implementations for the transport seam, `quote` for the
price snapshot, `logger`, `debug` for `/healthz`, `/readyz`, `/metrics` and
`/debug/pprof`, and `config` and `env` for the platform part of the environment
(`docs/adr/fxts_risk/0007`).

What is shared is plumbing and contracts, never a framework: this process has its own
`main`, nothing registers with anything, and there is no compose file, no `.env.example`
and no script in the shared module — this service runs against trading's stack, which is
described in `fxts_risk/README.md`.

Importing the parser is what mattered more than importing the seam. Two parsers that
disagree about what a valid quote or a valid event is means this service prices something
trading would refuse, so the parsing rules are now literally the same code — including
the refusal of the original spec's `qoutes` spelling, which no decoder in this family
accepts any more. What a refused batch costs this service is a metric and a warning line,
not a dead-letter entry (`docs/adr/fxts_risk/0010`).

Three things are deliberately kept here rather than shared:

- **The freshness rule.** The shared cache answers "what is the newest price I hold, and
  how old is the stalest"; whether that is fresh enough to liquidate an account with is
  this service's question, so `QUOTE_MAX_AGE` and the `tooOld` comparison are local and
  the cache takes only the clock-skew limit as a parameter (`docs/adr/fxts_risk/0007`).
- **The stop-out vocabulary.** Margin Level, Equity, Used Margin, Unpriced and the close
  claim exist nowhere else in this family, and trading holds no opinion about any of them.
- **The claim and its attempts.** One `close_id` reused across retries with a fresh
  `command_id` per attempt is this engine's contract with trading, not the wire's.

No service dead-letters except trading, which owns `<topic>.dlq` for the topics it
consumes. Two services writing to one dead-letter topic would make it ambiguous who wrote
the entry, and this service's refusal of a message costs it nothing it cannot report in a
counter (`docs/adr/fxts_risk/0010`).

## Where this diverges, and why

- **Two transports behind one seam, and the facts Pulsar's client cannot give come from
  its admin API.** Trading compiles both transports and lets `MQ_KIND` pick one, and so
  does this service, through the same `broker` package (`docs/adr/fxts_common/0002`). The
  transport requirement it was said to have was never Kafka-specific: it is a cursor that
  moves only after the decision was published, and Pulsar acknowledges a message on
  exactly that condition. What this service needs from that seam is the two reads the Go
  client has no way to answer — whether a topic already exists, and how many messages a
  subscription still owes — because a startup gate and `fxts_risk_consumer_lag` have no
  other source on Pulsar, which is why `PULSAR_ADMIN_URL` is required wherever the kind
  is Pulsar (`docs/adr/fxts_common/0009`, `docs/adr/fxts_risk/0006`). A subscribe would have
  answered the first question by creating the topic, which is the failure the gate exists
  to catch. Running a real broker is what settled which endpoints those two reads are: a
  topic's `/partitions`, because `/metadata` answers 404 for a topic that exists, and the
  stats of each `…-partition-N`, because a partitioned topic answers 404 at its own name.
- **Nothing is written.** Trading writes its own database. Every effect here is a
  command on `fx.orders`. Trading enforces the close-once and order guards; it does not
  re-evaluate the risk engine's Margin Level
  (`docs/adr/fxts_risk/0001`).
- **No topic is created, by anything in this process.** `fx.orders`, `fx.quotes` and
  `fx.trades` exist before it starts, and neither client can be told to decline a
  broker's offer to make one: Pulsar's Go client has no auto-creation option at all and
  creates a missing topic on both a producer and a subscribe whenever the namespace
  allows it, and on Kafka whether a send creates a topic is a broker setting this
  service cannot read. So the gate's answer is kept as a set and carried into every
  producer and consumer, which refuses a name outside it before contacting the broker
  (`docs/adr/fxts_common/0003`, `docs/adr/fxts_risk/0009`). What that rules out is a typo in
  `TOPIC_*` becoming a one-partition topic nobody publishes to; learning a new topic name
  means creating it in trading's stack and restarting.
- **Each snapshot uses one transaction.** Startup and periodic repair read the
  whole book; a trade-triggered read filters both queries to the same account IDs.
  Reading all open orders for those IDs avoids decisions from half a transaction.
- **Existing cursors resume; initial positions differ.** The quote consumer
  starts from the beginning to warm its cache. A new trade subscription starts
  at the end because the initial snapshot already supplies the book. Replayed
  trade successes cause redundant reads, not duplicate credits. Persistent
  topics still matter for delivery and timely refreshes.
- **Both transports are tested against the broker they talk to.** The adapter's unit tests
  drive it against a fake — a fake admin API for Pulsar, a fake consumer for both — and
  they live with the adapter in `fxts_common/broker`, because that is the code making
  those decisions. What a broker does with a message is the integration suite's job: a
  close surviving with its key and header, an acknowledged message not coming back and a
  nacked one coming back, `Key_Shared` giving one account to one consumer, the backlog the
  admin reports being the lag the metric shows, and a name nobody created being refused
  while the broker's topic list stays as it was. The whole-loop test in `internal/risk`
  follows `MQ_KIND`, so one liquidation is proved through trading on whichever transport
  is being run rather than on whichever the test was written against, and it asks
  "may I run?" the same way every other integration test in this family does
  (`fxts_common/itest`).

## What is deliberately not here

- **No margin-call warning.** One threshold, one action. A warning with no consumer is a
  metric nobody alerts on and a log line nobody reads, and the level at which it would
  fire is a number someone has to keep correct.
- **No second instance.** No leader election, no sharding, no distributed claims. Two
  engines would both ask for the same close, and the `close_id` they each invent would
  be different (`docs/adr/fxts_risk/0004`). Trading's own serialization makes that harmless rather
  than dangerous, which is why one instance is a simplicity choice rather than a
  correctness requirement. Running a second one with the same `INSTANCE_ID` is the
  interesting case: they share the quote group, so one process gets no partitions, holds
  no prices, and reports every account `Unpriced` — `quotes_held=0` on its `risk.evaluate`
  line and `fxts_risk_quote_symbols=0` on `/metrics`, and it decides nothing. That is the
  safe direction rather than a wrong liquidation, which is
  the same property that makes a stopped feed safe.
- **No partial closes,** because `closes.order_id` is unique and `orders.status` has no
  partial state: there is nothing to represent.
- **No per-account or per-symbol metric labels.** The view is the whole book, and a
  label per account would make `/metrics` the expensive thing about this service. The two
  labels that exist — refusal `code` and lagging `topic` — are the two an operator can
  act on.
- **No bound on the price cache or the account view.** Both are bounded by trading's book.
  A cap here would evict a position this engine is watching, and an evicted account stops
  being decided without anything saying so.
- **No user, owner, or owner-facing anything.** `account_id` is the only identity here.
  The `user_id` a `FORCE_CLOSE` carries is the contract's named no-owner id,
  `wire.UserUnknown`, and `user_id` on an incoming event is a field this service never
  reads: a valid success triggers the same account refresh whether or not it names
  an owner (`docs/adr/fxts_risk/0002`).
- **No dead-letter producer.** Trading owns `<topic>.dlq` for the topics it consumes. A
  second writer would make an entry's author ambiguous, and this service cannot repair a
  message it cannot parse any better than trading can.
- **No market data ingestion, no order routing, no database of its own.** It reads,
  decides, and asks.
