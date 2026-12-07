# 1. The risk engine holds an in-memory account view, and Postgres still decides

Status: accepted

> **2026-12-07 amendment — [trade replay fence](../../review/risk-replay-fence.md).**
> Keep the in-memory decider and no reads on quote ticks. The decision below originally
> maintained that book from event payloads. Risk now treats each valid trade success
> as a request to read the affected accounts and open orders together from trading's
> primary, and retains periodic full reconciles. Trading checks whether an order can
> close, not whether the account still breaches the risk threshold: it cannot undo
> a false stop-out caused by replaying an old balance.

## Context

`fxts_trading` deleted its in-memory account cache (`docs/adr/fxts_trading/0005`,
superseded by `docs/adr/fxts_trading/0010`)
because a second decider there could accept margin that did not exist. A stop-out
engine has the same shape of problem with the opposite danger: deciding a Margin
Level needs Balance and the open orders of every account in front of a quote stream,
and reading Postgres per tick would put a risk decision on the trading hot path.

## Decision

Keep the whole account view in memory — Balance, and each open Order's symbol, side,
Amount, `order_quote` and Margin — loaded once from the Read Views at startup, then
maintained from `fx.trades`, then reconciled against Postgres on an interval with the
database winning. Memory decides *whether* an account is stopped out; it never decides
anything else. The close itself is a `FORCE_CLOSE` message, and every guard on it is
re-evaluated inside trading's transaction, under the row lock, at a price trading
fetches then.

## Consequences

- A stale in-memory number can cause a close that Postgres will refuse or later accept,
  or a close that never happens. Both are recoverable, because trading re-reads the
  order row and the quote inside the transaction and answers `ORDER_NOT_OPEN`,
  `QUOTE_STALE` or `NO_QUOTE` rather than acting on this service's arithmetic.
- Nothing here can accept money that does not exist: this service only ever removes
  positions, and it never writes to either database. `docs/adr/fxts_trading/0010` stays intact —
  the deleted decider there was one that could approve an order.
- `fx.trades` is at-least-once and can be missing (`docs/fxts_common/MESSAGES.md`), so
  reconciliation is not optional. The `quota = balance − Σ margin` invariant is checked
  on each reconcile and counted as drift when it disagrees — that is how a lost event
  becomes visible instead of silently wrong.
- Reconciliation is a full replace of the account and order sets, so an account or
  position that disappears from Postgres disappears here too. Pending-close markers
  survive it, since an emitted close is still in flight.
- State is not observable to callers. The Postgres rows are the truth; `/metrics`
  reports how much is cached and how much of it drifted.
