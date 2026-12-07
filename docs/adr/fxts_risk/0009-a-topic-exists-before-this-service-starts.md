# 9. A topic exists before this service starts, whoever created it

Status: accepted. Continues [ADR-0005](0005-the-service-refuses-to-start-rather-than-reporting-readiness.md)'s
gate and the no-create rule added by [ADR-0006](0006-pulsar-is-the-second-adapter-and-its-facts-come-from-the-admin-api.md);
it moves that rule into the shared seam and adds the one thing this service required
that trading did not.

> **2026-12-07 amendment — [trade replay fence](../../review/risk-replay-fence.md).**
> Topic verification and durable cursors remain required. Redelivered successes
> now trigger a primary read instead of applying close deltas to a snapshot.
> Cursor loss still delays refreshes or causes redundant work.

## Context

The rule is old and this service invented it: neither client can be told to decline a
broker's offer to make a topic. Pulsar's Go client has no auto-creation option at all
and creates a missing topic on a producer and on a subscribe whenever the namespace
allows it; on Kafka whether a send creates a topic is a broker setting this service
cannot read. So the gate asks, keeps the answer as a set, and every producer and
consumer refuses a name outside that set before contacting the broker. What it prevents
is a typo in `TOPIC_*` becoming a one-partition topic nobody publishes to — and, for
`fx.orders`, an unpartitioned one, which breaks trading's partitioning silently rather
than loudly.

The migration moved the seam into `fxts_common`, which made two things newly visible.
The verified set and its refusal are now the seam's, so trading gets the same rule it
used to enforce only in its own copy (`docs/adr/fxts_common/0003`, `docs/adr/fxts_trading/0017`).
And the second half of the rule — `PULSAR_ADMIN_URL` is required wherever `MQ_KIND` is
`pulsar` — was this service's requirement alone, enforced here while trading accepted
`MQ_KIND=pulsar` without it (`docs/adr/fxts_common/0009`).

Deleting this repo's `compose.yaml` is part of the same decision. A compose file here
would have implied this service creates the topics, and it does not: the three topics
are trading's, and it is trading's stack that creates them.

## Decision

`cmd/riskd` builds one `*broker.Topics` from the gate and hands it to every producer and
consumer. Under `MQ_KIND=kafka` the gate is the admin client's list; under
`MQ_KIND=pulsar` it is `pulsar.Gate(ctx, PULSAR_ADMIN_URL, topics)`, which asks the HTTP
admin API for each topic's `/partitions` — `/metadata` answers 404 for a topic that
exists, and a partitioned topic answers 404 at its own name, so the stats of each
`…-partition-N` are what lag is read from. The same admin URL is the source of
`fxts_risk_consumer_lag`, which is why it has no fallback: the `pulsar://` protocol
answers neither question.

Auto-creation stays off. `ErrTopicNotVerified` is returned by a producer asked for an
unverified name and by a consumer whose topic list was never verified, and a startup
gate that cannot reach the admin API reports the admin as unreachable rather than
concluding that the topics are missing.

## Consequences

- A `MQ_KIND=pulsar` deploy of this service is unchanged: `PULSAR_ADMIN_URL` was already
  required here. A deploy of *trading* that set `MQ_KIND=pulsar` without it now fails at
  startup instead of discovering at the first publish that nothing had been verified.
  That is the convergence, and it is a behaviour change for trading rather than for this
  service (`docs/adr/fxts_trading/0017`).
- Learning a new topic name still means creating it in trading's stack and restarting
  both services. Nothing in this repo creates one, and nothing in the shared module does
  either.
- On Pulsar a bare name is asked about as `persistent://public/default/<name>`, which is
  where trading's topics live, and `non-persistent://` is refused: its cursor does not
  survive the broker restarting, and a group that starts over replays close deltas
  against a snapshot that already contains them.
- The gate is still worth having even though trading's stack creates the topics: it is
  the only place that notices a typo before a message is offered to a broker that would
  invent a topic.
