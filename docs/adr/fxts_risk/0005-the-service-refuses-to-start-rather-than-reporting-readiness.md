# 5. The service refuses to start rather than reporting readiness

Status: accepted, amended by [ADR-0008](0008-readyz-reports-what-the-gate-refused-to-start-without.md)
and [ADR-0011](0011-a-book-with-no-accounts-in-it-is-a-state-of-the-book-not-a-failed-read.md).
The gate stands exactly as written here. Two things are superseded: the second decision —
that there would be no readiness endpoint — and, in the docs that restate this gate, the
reading that a first snapshot returning no rows fails it. Only a snapshot that fails to *read*
does. "Everything readiness would report here is a reason not to start" is true, and it still
leaves a deployment unable to tell a risk process that has finished connecting from one that
has been restarting for four minutes.

> **2026-12-07 amendment — [trade replay fence](../../review/risk-replay-fence.md).**
> The startup gate is unchanged. At runtime the process stays up on a database
> failure, but it no longer advances affected accounts from trade payloads alone.
> A failed scoped read holds their decisions and leaves the trade job unacknowledged;
> unrelated accounts continue on quotes.

## Context

A risk engine that is up but blind is worse than one that is down: an operator sees a
running process and assumes accounts are being watched. The obvious design — a readiness
endpoint that reports stale quotes, a dead consumer or a failed reconcile — lets that
process stay up while it decides nothing.

## Decision

`/healthz` answers `200 ok` whenever the process is running, and nothing else. What
would have been readiness checks became startup requirements instead: trading's
Postgres must answer a ping, and `fx.orders`, `fx.quotes` and `fx.trades` must already
exist. Topics are trading's stack's to create, and this service cannot leave that rule
to broker configuration, because neither client can decline a broker's offer to make a
topic it does not know: `pulsar-client-go` v0.21.0 has no auto-creation option at all,
and against a namespace whose policy allows it both creating a producer and subscribing
answered a missing topic by creating it and reporting success (ADR-0006), while on Kafka
whether a send creates a topic is the broker's `auto.create.topics.enable` — a setting
this service neither reads nor controls. So the gate's answer is kept: the topics it
confirmed exist become a set, `broker.Topics`, and that set is what every producer and
consumer in the process is built with. A name outside it is refused locally, before any
request leaves the process. The gate itself asks the admin API before anything
subscribes, so a missing topic is fatal rather than conjured into being (ADR-0006).
Anything else a future reader might want here lives in `/metrics` and the log, not in
the health response.

## Consequences

- Startup failure names what was missing and exits non-zero. The database ping is
  retried a bounded number of times, because a Postgres container still coming up is
  not a crash; a missing topic is fatal on the first look.
- The rule holds after startup too, as far as this process can hold it. Nothing can
  hand a producer or a consumer a name the gate did not confirm — a whole burst is
  refused rather than the unverified message inside it, so an account is never
  half-liquidated — and a topic deleted while the process runs stays deleted: its
  producer keeps sending to the name it was given, and the broker answers that, so the
  re-creation would be the broker's doing on a cluster configured for it rather than
  this service's. Trading's stack has auto-creation off either way. Learning a new
  topic name means creating it and restarting, which is the same gate reporting it one
  process later.
- Nothing can depend on the health body, so nothing can be broken by it getting more
  honest later. Build info is logged once at startup instead of being served.
- Runtime is deliberately softer than startup: a Postgres outage after startup does not
  stop the service. The snapshot plus `fx.trades` keep the view live, closes still
  publish over the broker alone, and `fxts_risk_sync_failures_total` plus a `WARN`
  per failed reconcile are how that shows. Stopping during a database blip would
  remove all protection to avoid deciding from a slightly older view.
- A terminal consumer error ends the process, since health can no longer report it and
  the restart is the only path back to a truthful view.
- Partition counts are not checked at startup. The topic must exist; how it is
  partitioned is the operator's business, and this service keys by `account_id` and
  tolerates whatever it finds.
