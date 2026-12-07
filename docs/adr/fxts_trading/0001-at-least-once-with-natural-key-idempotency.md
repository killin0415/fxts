# 1. At-least-once delivery, with natural keys as the idempotency keys

Status: accepted, amended for balance movements (see below).

## Context

A consumer that commits its offset before it writes, or writes before it commits,
has two failure modes and both lose money: commit-then-write drops a command on a
crash, write-then-commit applies it twice. We cannot make either impossible with a
transport — Kafka and Pulsar are both at-least-once here, and we refuse to pay for
a transactional producer on either.

The obvious fix is a dedupe ledger: insert the `command_id` in the same transaction
as the work, and skip a command whose id is already there. That adds a table, a
write and an index on the hot path, forever, to solve a problem that the row keys
already solve.

## Decision

Acknowledge after the database transaction commits, and make the row's own primary
key the idempotency key.

- `account_id`, `order_id` and `close_id` are caller-supplied UUIDv7s. The service
  never mints an id, so a redelivered command collides with the row it already
  wrote rather than writing a second one.
- A collision is answered by reading the stored row and reporting it: `OK`, with the
  numbers the first attempt committed. Not a conflict, and not a recomputation at a
  price that has since moved.
- The offset commit happens after the commit *and* after the `fx.trades` publish, so
  an event is never published for work that is not durable.
- A crash in between redelivers the batch. That is the design working, not a
  failure: replay is expected and the keys absorb it.

## Consequences

- Redelivery costs one extra transaction and one extra event, never extra money.
  Pinned by `TestEngineAbsorbsARedeliveredJob`.
- Consumers can see the same `command_id` twice, with identical payloads. Any
  consumer that must not react twice dedupes on `command_id` — the same argument we
  made about our own keys applies downstream.
- Idempotency only holds for a replay of the *same* payload. A different payload
  with the same `order_id` is a genuine id collision and answers
  `ORDER_CONFLICT`; a different `close_id` on an already-closed order answers
  `ORDER_NOT_OPEN`. Both are business answers, not retries.
- The rule cuts the other way too, and is worth stating plainly: a flush that runs
  out of its shutdown budget publishes its answers but does not acknowledge, so the
  same command can be answered `FAILED` and then, on redelivery, `OK`.
  `docs/fxts_common/MESSAGES.md` documents this as part of the contract.
- There is no DLQ for failures and no produce retry: see ADR-0008 for why a lost
  event is recoverable from Postgres.

## Amendment: balance movements

An account ID identifies a balance, not an individual deposit or withdrawal.
Unlike a place or close, two distinct commands on that same row may legitimately
carry the same amount. Trading therefore keeps a private `balance_movements`
receipt keyed by `command_id` specifically for `UPDATE_BALANCE`. Matching replays
report the absolute post-state from the original transaction. The account change
and receipt are atomic; no other command adds a receipt. See
`docs/fxts_trading/DATABASE.md` for retention and the pre-upgrade offset boundary.
