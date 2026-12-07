# 10. The contract refuses more than this engine used to accept

Status: accepted.

> **2026-12-07 amendment — [trade replay fence](../../review/risk-replay-fence.md).**
> The parser rules below still apply. The original “Risk does” descriptions of
> applying an accepted balance or PnL directly are historical: a valid success
> now wakes a read, and only the resulting database rows refresh the book.

## Context

This service's decoders were written to be as permissive as trading's were at the time
they were copied, on the reasoning that a message one service accepts must be a message
the other accepts too. They were permissive in ways the contract no longer allows, and
the permissiveness was not harmless here: this engine applies what it reads to a book it
then decides liquidations against.

Its own `CloseData()` required only `order_id`. A close event with no `symbol` was
applied, and the view removed a position by symbol — so an event naming no symbol removed
nothing while the claim was cleared, leaving a position this engine believed was open on
an account it had just stopped out. Its `ParseEvent` ignored `schema_version`, so a
message from a future trading decoded as if it spoke this service's version. An event
whose `account_id` was not a UUID reached the caller as a string and was dropped there
after the parse had said nothing was wrong.

One of the three copies also differed in the other direction: the quote parser here
tolerated the original spec's `qoutes` spelling as an alias, which no other decoder in
the family accepted.

## Decision

This engine reads the wire through `fxts_common/wire` and refuses what that package
refuses. Nothing local loosens it again:

| What arrives                    | `wire` says                     | What the engine does        |
| ------------------------------- | ------------------------------- | --------------------------- |
| `schema_version` other than 1   | `ErrSchemaVersion`              | skipped, counted, logged    |
| `account_id` that is not a UUID | decode error                    | skipped, counted, logged    |
| OK close event with no `close_id`, `order_id` or `symbol`, or `close_quote` not positive | refused | skipped, claim kept, reconcile corrects the view |
| OK place event with no order/symbol, an amount out of range, or a price of zero | refused | skipped, counted, logged    |
| account event with no `account_id` | refused                      | skipped, counted, logged    |
| a quote batch that leaves no usable quote, or the `qoutes` spelling | refused | skipped, counted as a decode failure, warned |
| `balance_change` negative       | accepted, deliberately | applied — it is the only record of a close that lost money |

`Event.Account()` is the only way to read the account an event names: it returns whether
an account could be named at all, so a message with no `account_id` cannot quietly become
the zero UUID and be applied to an account that exists.

A `FORCE_CLOSE` is built with `wire.NewCommand`, so its envelope is stamped by the
contract rather than assembled field by field. The bytes are the same as the deleted
`Marshal()` produced — including `user_id` carrying the no-owner id, which the contract
calls `wire.UserUnknown` and this service called `model.NoUser` (`docs/adr/fxts_risk/0002`). What
changed is the failure path: the old `Marshal()` panicked on an error it judged
impossible, and the new one returns one. A command that cannot be built now releases the
claim, logs, and lets the next pass try again — a malformed liquidation is no longer a
reason for the process to die holding every other account's decision.

## Consequences

- A close event missing a field the contract needs no longer removes the claim without
  removing the position. The claim stays, the retry publishes again, trading answers
  again, and a reconcile eventually replaces the view from the database. The engine
  prefers being wrong and correcting to being wrong and silent, and this is the case
  where the two used to differ.
- A malformed `fx.quotes` message, or an event the contract refuses, is now a visible
  count and warning rather than an empty batch that decided nothing quietly:
  `fxts_risk_decode_failures_total` is new with this change. Nothing here dead-letters:
  trading owns `<topic>.dlq` for the topics it consumes, and a second writer would make
  an entry's author ambiguous (`docs/adr/fxts_risk/0007`).
- Money arrives as `wire.Amount`, which reads a quoted decimal string or a bare JSON
  number and always writes `Scale` decimals. It is looser on input than this service's
  `decimal.Decimal` field was, and identical on output, so what this engine publishes
  cannot drift from what trading parses.
- The producer that gets caught by this is the one with a broken field name: a `qoutes`
  publisher now produces a refused batch on both services, which is a misspelling an
  operator can see in a counter rather than a risk engine pricing symbols that never
  move (`docs/adr/fxts_common/0005`).
- Version skew is now loud in both directions. A trading that publishes `schema_version:
  2` is refused rather than decoded as version 1, and the refusal says which version this
  service speaks.
