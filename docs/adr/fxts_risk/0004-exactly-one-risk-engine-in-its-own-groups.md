# 4. Exactly one risk engine, in its own consumer groups

Status: accepted

> **2026-12-07 amendment — [trade replay fence](../../review/risk-replay-fence.md).**
> The single-instance decision stands. Full snapshots cover every account; a
> shared trade group splits *refresh notifications*, not ownership of account
> rows. Independent processes would still have independent close claims.

## Context

`fx.trades` is partitioned across the members of a consumer group, so two instances in
one group would each hold half the events and half the accounts — a risk engine that
silently stops watching half the book. `fx.quotes` is the opposite: broadcast, one
subscription name per instance (`docs/adr/fxts_trading/0004`).

## Decision

Run exactly one instance, in groups nobody else uses — `fxts-risk-trades` for
`fx.trades` and `fxts-risk-quotes-<INSTANCE_ID>` for `fx.quotes` — and publish to
`fx.orders`. Single-instance is a documented invariant, not an enforced lock.

## Consequences

- There is no failover: while this process is down, nothing is stopped out, and
  nothing clamps — trading neither clamps nor margin-calls (`docs/fxts_trading/DATABASE.md`). That
  is why a snapshot that fails to read at startup exits rather than serving no view at all
  (an empty book is a different thing — `docs/adr/fxts_risk/0011`).
- A second instance would double-publish closes. The damage is bounded — `closes.order_id`
  is unique, so the loser answers `ORDER_NOT_OPEN` — but the metric would lie about who
  decided what.
- Never joining `fxts-trading-orders` or `fxts-trading-accounts`: a shared group takes
  partitions away from trading, which would make trading slower to protect itself.
- `INSTANCE_ID` must be unique per process, since the quote group is named after it and
  two instances with the same id would split the broadcast.
- On Pulsar the same two names are subscriptions rather than groups (`docs/adr/fxts_risk/0006`):
  `fxts-risk-trades` is a `Key_Shared` subscription on `account_id`, and a quote
  subscription named after this instance is how broadcast is spelled there, because the
  Go client has no Broadcast type.
