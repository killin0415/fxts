# Messages

The wire contract, owned here so it is spelled one way. `wire` is the
machine-readable version of this document; the two are kept in step, and this is
the one a producer or a consumer codes against. A service reads and writes
through `wire` rather than redefining a field, inventing a code, or naming a topic
of its own.

Everything is JSON on a UTF-8 payload: no schema registry, no envelope encoding.
Message keys are the lowercase UUID string of the partition key.

Money is exact (`docs/adr/fxts_common/0005`). A money field is a decimal string
with exactly `wire.Scale` (10) decimal places when written; a reader accepts a
quoted decimal string or a bare JSON number, because producers in this family do
both. Nothing routes money through a float.

Ids are UUIDv7 strings, and `uuid.UUID` is the type every service uses for them.

## Topics

| Topic | Partitions | Key | Producers | Consumers | Group |
|---|---|---|---|---|---|
| `fx.orders` | 6 | `account_id` | gateway, risk engine | trading | shared |
| `fx.accounts` | 6 | `account_id` | gateway's `accountctl` | trading | shared |
| `fx.quotes` | 1 | `symbol` | market data | trading, risk, gateway | per instance |
| `fx.trades` | 6 | `account_id` | trading | risk, gateway | shared |
| `fx.orders.dlq` | 1 | as received | trading | operators | — |
| `fx.accounts.dlq` | 1 | as received | trading | operators | — |
| `fx.quotes.dlq` | 1 | as received | trading | operators | — |

Delivery is **at-least-once** on every topic, in both directions: a message can
arrive twice, and the service that owns the state answers a redelivery with the
same answer it gave the first time. A message is never acknowledged before the
work behind it is durable (`broker.Job.Commit`).

The names are identity, not configuration. `wire.TopicOrders`,
`wire.TopicAccounts`, `wire.TopicQuotes`, `wire.TopicTrades` are the defaults a
service falls back to; each service still takes its topic names from its own
environment, because a consumer pointed at another deployment's namespace streams
a state that is silently partial. Group and subscription names are per service and
per instance, never shared between them.

Whoever operates the cluster creates these topics — `fxts_trading`'s one-shot for
a fresh stack, an operator elsewhere. A process never creates one, and refuses to
use a name it could not confirm (`docs/adr/fxts_common/0003`). An auto-created
topic has one partition, which is a throughput cap nobody notices and a reason a
same-account race cannot happen.

`fx.orders` carries `PLACE_ORDER`, `CLOSE_ORDER` and `FORCE_CLOSE`. `fx.accounts`
carries `CREATE_ACCOUNT`, `UPDATE_BALANCE` and `DELETE_ACCOUNT`. Command type
selects the code path, not the topic: a `PLACE_ORDER` published on `fx.accounts` is
executed. Topic choice is about who publishes what and how the load splits.

Keying by `account_id` means one account's commands, and one account's events,
land on one partition, so a per-account sequence keeps its order. Nothing else
about partitioning is a correctness guarantee: Postgres decides concurrency.

`fx.quotes` is broadcast: every instance receives every message, because a close
has to be priced from a price the process handling it has seen. Only `fxts_trading`
publishes to a dead-letter topic; a service that published to one would be
creating a topic it does not own.

## Command Envelope

Every command on a command topic:

```json
{
  "schema_version": 1,
  "command_id": "0196b3f2-7c1f-7000-8a21-3e0f9c1d2a44",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "timestamp": 1763942400000000000,
  "payload": { }
}
```

| Field | Type | Rules |
|---|---|---|
| `schema_version` | int | `wire.SchemaVersion`, which is 1. Written by `wire.NewCommand`; a reader accepts 0 or 1 and refuses anything else. |
| `command_id` | UUIDv7 string | Unique per publish attempt. Echoed in the event, so it is the correlation key and a consumer's dedupe key. |
| `command_type` | string | One of the six below. Anything else is dead-lettered as `UNKNOWN_COMMAND` by the executor. |
| `source` | string | One of the five values below. Anything else is `VALIDATION`. |
| `timestamp` | Unix nanoseconds | Positive. Accepted as a JSON number or a quoted decimal string. |
| `payload` | object | Required, per-command shape below. |

`schema_version` is stamped, never negotiated. Zero on the wire means a producer
that predates the field, which is not a producer speaking a different shape, so it
is accepted; a version this service has never heard of is refused with
`wire.ErrSchemaVersion` rather than applied, because applying a shape one cannot
name is how two services end up with different books.

### `source`

Who published it, and nothing more: a value grants no permission except the one
rule below (`docs/adr/fxts_trading/0011`).

| Value | Who | Notes |
|---|---|---|
| `GATEWAY_USER` | `fxts_gateway`, acting for a user whose role is `user` | Stamped from the gateway's own `users` row; a client never sends `source`. |
| `GATEWAY_ADMIN` | `fxts_gateway`, acting for a user whose role is `admin` | Attribution only. An admin can reach no account it does not own and cannot send `FORCE_CLOSE`. |
| `ACCOUNTCTL` | `fxts_gateway/cmd/accountctl`, which provisions and funds accounts | The only source that creates accounts. |
| `RISK_ENGINE` | the risk engine | The only source `FORCE_CLOSE` is honored from. |
| `USER` | retired | Still accepted: rows written before the rename carry it, and `cmd/loadgen` publishes it. Nothing in production produces it. |

**Who mints what.** The gateway mints `account_id` (`accountctl`), `order_id` and
`close_id` (`POST /orders`), and a fresh `command_id` for every publish attempt. The
risk engine mints its own. So a retry after a lost publish arrives with the same
natural key and a new `command_id`, and the executor answers it as a duplicate —
correlation on `command_id` identifies an *attempt*, not a request.

`timestamp` is the moment the sender produced the command, checked twice by the
executor with `Command.CheckAge`:

- More than the executor's `CMD_MAX_SKEW` (default 5s) **ahead** of its clock →
  `FUTURE_TIMESTAMP`.
- Older than its `CMD_MAX_AGE` (default 30s) → `STALE_COMMAND`.

Replaying a minute-old order against today's price would trade at a market the
sender never saw, so a refusal is the correct outcome. Both limits are inclusive at
the boundary. The executor stores this timestamp on the row it writes, so a
replayed command carries the time the sender stamped rather than the time it
happened to be applied.

## Commands

`wire.NewCommand` builds an envelope from the publisher's own clock and a freshly
minted `command_id`; `wire.ParseEnvelope` decodes and structurally validates one,
and `wire.ParsePayload` dispatches the payload by `command_type`. Payload
validation is per command type, and a payload that will not be applied blind is
refused there.

### `PLACE_ORDER` — topic `fx.orders`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "order_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44",
  "symbol": "EURUSD",
  "side": "BUY",
  "amount": 100
}
```

- `order_id` is the caller's id and the row's primary key: the idempotency key, so
  re-sending the same command is safe and re-sending a *different* order with the
  same `order_id` is `ORDER_CONFLICT`. For orders from the gateway it is a UUIDv7
  the gateway minted and returned in the `202` response.
- `symbol`: 6–9 uppercase letters (`EURUSD`, `GBPUSD`, `KRMUSD`), which is what
  `wire.ValidSymbol` says.
- `side`: `BUY` or `SELL`.
- `amount`: integer units, greater than zero, at most `wire.MaxAmount`
  (1 000 000 000). Sent as a JSON number; a quoted decimal string is also accepted.
  Not money, so never a decimal.
- `user_id` is stored, never validated (`docs/adr/fxts_trading/0009`). The gateway
  keeps the user↔account binding and stamps `user_id` from it.

Priced against the freshest live quote: a BUY opens at the **ask**, a SELL at the
**bid** (`wire.PlaceOrderPayload.OpenPrice`). Margin is `price × amount /
wire.Leverage`, leverage fixed at 10 (`wire.PlaceOrderPayload.Margin`). That margin
is rounded per order to the ledger's ten decimals before it is taken from
**quota**; balance is untouched. A duplicate within the command's age window
reports the original fill even if the quote is no longer available.

`wire.MaxAmount` exists because margin is `price × amount / 10`: without a bound,
only `numeric(38,10)` catches an oversized one, and that rejection rolls back a
whole batch rather than one order.

### `CLOSE_ORDER` / `FORCE_CLOSE` — topic `fx.orders`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "close_id": "0196b3f2-4444-7000-8a21-3e0f9c1d2a44",
  "order_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44"
}
```

The payload carries no symbol, no side and no amount on purpose: the order row is
the only trustworthy source of those, and it is what the arithmetic is computed
from. One shape covers both commands (`wire.CloseOrderPayload`) because they share
one code path and differ only in who may send them.

- `close_id` is the caller's id and the close row's primary key: what makes a
  redelivered close change nothing a second time.
- `order_id` must name an `OPEN` order owned by `account_id`.
- `user_id` must parse, and nothing records it: `closes` has no user column and the
  executor takes every number from the order row. A publisher with no owner to name
  sends `wire.UserUnknown` — the all-zeroes UUID — rather than an id it did not read,
  which reads as *no owner was considered* instead of a plausible binding
  (`docs/adr/fxts_risk/0002`).
- `FORCE_CLOSE` is honored **only** from `source: "RISK_ENGINE"`; from any other
  source it is `VALIDATION` — including `GATEWAY_ADMIN`, which is attribution and
  not a capability. That authorization lives in the executor, not in `wire`.

A long closes at the ask, a short at the bid. The close releases the margin back to
quota, so an account whose only position was this order ends up with nothing locked.

### `CREATE_ACCOUNT` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "balance": "1000.0000000000"
}
```

- `balance`: non-negative decimal, USD. Seeds **both** balance and quota: a brand
  new account has nothing locked, so all of it is free margin.
- `account_id` is the idempotency key. A replay is `OK` with `"duplicate": true`.
  An `account_id` that already belongs to a different `user_id` is refused
  (`VALIDATION`), and that is the only user-related check in the executor.

### `UPDATE_BALANCE` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "delta": "-250.5000000000"
}
```

A signed delta, applied to both balance and quota. A negative delta may take both
negative: an operator can withdraw more than the account holds, and the executor
neither clamps nor margin-calls. The account must be `ACTIVE` for a new movement.

`command_id` is the idempotency key for this delta. Trading commits a receipt
with the balance change. Redelivery of the same command echoes its original
`balance_after` and `quota_after`, even when a later movement or deletion changed
the account. Reusing the ID with different account, user, source, envelope
timestamp or delta is `VALIDATION`; two distinct IDs with the same delta are
two legitimate movements. The normal envelope age guard still applies.

### `DELETE_ACCOUNT` — topic `fx.accounts`

```json
{
  "user_id": "0196b3f2-1111-7000-8a21-3e0f9c1d2a44",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44"
}
```

Soft delete: `status` becomes `DELETED`, the row stays. Only **open** orders block a
deletion (`ACCOUNT_HAS_OPEN_ORDERS`) — closed positions are history, and refusing
them would mean an account that ever traded could never be removed. A close against
a `DELETED` account is still honored, because the margin was already taken and
refusing the credit would destroy value.

## Balance and quota

Two numbers, and mixing them up is the easiest way to get this wrong:

- **balance** = the operator's number plus realized PnL.
- **quota** = free margin = `balance − Σ(margin of OPEN orders)`.

| Event | balance moves by | quota moves by |
|---|---|---|
| `CREATE_ACCOUNT` | +`balance` | +`balance` |
| `UPDATE_BALANCE` | +`delta` | +`delta` |
| `PLACE_ORDER` | nothing | −`margin` |
| `CLOSE_ORDER` / `FORCE_CLOSE` | +`balance_change` (the PnL) | +`balance_change + margin` |

The close row's `balance_change` is the realized PnL **and nothing else**. The
margin goes back to quota, not to balance: a place took it from quota and never
touched balance, so crediting it to balance as well would pay the same money twice.

The invariant that follows, and that holds in Postgres at all times:

```
quota = balance − Σ(margin of orders with status = 'OPEN')
```

A reader of `fx.trades` that keeps its own view of an account reconstructs these
two numbers from the data blocks below, and is wrong about them until it has seen
every event for that account. That is why an event's money is exact.

## Quotes — topic `fx.quotes`

One message is one snapshot of the market, and every symbol in it shares the
message's timestamp:

```json
{
  "timestamp": 1763942400000000000,
  "quotes": [
    { "symbol": "EURUSD", "ask": "1.0851200000", "bid": "1.0850000000" },
    { "symbol": "GBPUSD", "ask": "1.2601000000", "bid": "1.2600000000" }
  ]
}
```

- `timestamp` is required and positive, as a JSON number or a quoted decimal
  string. It stamps every entry in the batch, and it is what freshness is measured
  against.
- Prices are positive decimals, quoted at up to 5 decimal places by the producer.
  `wire.ParseQuoteBatch` accepts any positive decimal and does not enforce the
  5-place convention.
- Entries with a bad symbol or a non-positive price are **dropped**, not rejected: a
  zero price is a valid-looking quote with a fresh timestamp, and it would silently
  price an order at nothing — for a risk service, it would decide a liquidation
  against a fiction. Dropping is counted, per service.
- **A batch with no usable quote left in it is an error.** Accepting one means a
  producer that renamed a field, or one that publishes `{"quotes": []}`, looks like
  a market that went quiet rather than a producer that is broken, and the
  consumer's prices quietly stop moving.
- The field is `quotes`, spelled that way and only that way. The original spec's
  `qoutes` is **not** accepted anywhere in this family: an unknown field decodes to
  nothing, so a producer carrying the misspelling publishes a batch with no prices,
  which is the error above. (`EGBPUSD` in the same spec was a typo for `GBPUSD`.)
- A batch stamped further ahead than the reader's clock skew allows is dropped
  whole, so a producer with a broken clock cannot pin a price that never expires.
- Last-wins by timestamp: a replayed or reordered batch cannot overwrite a newer
  price. That is `quote.Cache.Apply`.

`wire.QuoteBatch.Marshal` is how a producer that generates prices — a simulator, a
test — publishes: through the same type a consumer reads, so a message a consumer
is tested against is a message a real producer sends.

A consumer refuses to trade on a stale price. A quote older than its own
`QUOTE_MAX_AGE` is `QUOTE_STALE`; a symbol never seen is `NO_QUOTE`. A just-started
instance reads `fx.quotes` from the earliest offset, so it is normally priced
before its first command.

## Events — topic `fx.trades`

One event per command, and only after the transaction behind it committed:

```json
{
  "schema_version": 1,
  "command_id": "0196b3f2-3333-7000-8a21-3e0f9c1d2a44",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "account_id": "0196b3f2-2222-7000-8a21-3e0f9c1d2a44",
  "timestamp": 1763942400123456789,
  "status": "OK"
}
```

| Field | Type | Notes |
|---|---|---|
| `schema_version` | int | 1. Adding a field does not bump it; removing or changing meaning does. |
| `command_id` | UUID string | The command this answers. Dedupe on it; an event without one cannot be applied without double-counting, so it is refused. |
| `command_type` | string | Echoed from the envelope. An unknown type is refused rather than applied. |
| `source` | string | Echoed from the envelope. |
| `account_id` | UUID string | **Absent** when the payload could not be read at all — `Event.AccountID` is a pointer and `Event.Account()` says whether one could be named. The zero UUID would read as an account a consumer could look up. |
| `timestamp` | Unix nanos | When this event was produced, not the command's timestamp. |
| `status` | `OK` \| `REJECTED` \| `FAILED` | |
| `error_code` | string | Only on `REJECTED` and `FAILED`. |
| `error` | string | Human-readable, only on `REJECTED` and `FAILED`. Do not parse it — read `error_code`. |
| `data` | object | Only on `OK`. Money as strings. |

Money in `data` is always a string with exactly 10 decimals, because a JSON number
would re-round the exact decimal that was just written to Postgres.

### `data` shapes

`PLACE_ORDER`:

```json
{ "order_id": "…", "symbol": "EURUSD", "side": "BUY", "amount": 100,
  "order_quote": "1.0851200000", "margin": "10.8512000000" }
```

No `balance_after` / `quota_after`: several orders in one batch can touch one
account and only the last row's post-state would be reportable without a second
read. So a place moves no balance — it only adds a position.

`CLOSE_ORDER` and `FORCE_CLOSE`:

```json
{ "close_id": "…", "order_id": "…", "symbol": "EURUSD",
  "close_quote": "1.1000000000", "balance_change": "1.4880000000",
  "margin_returned": "10.8512000000",
  "balance_after": "1001.4880000000", "quota_after": "1001.4880000000" }
```

`balance_change` is the realized PnL; `margin_returned` is what was released back
to quota. On a replay of a close, `balance_after` and `quota_after` are absent —
the stored row says what was credited, which is the part worth reporting again.
Because they are absent sometimes, they are pointers, and absent means absent
rather than zero.

`CREATE_ACCOUNT`, `UPDATE_BALANCE`, `DELETE_ACCOUNT`:

```json
{ "account_id": "…", "balance_after": "1000.0000000000",
  "quota_after": "1000.0000000000", "delta": "-250.5000000000",
  "duplicate": true }
```

`delta` appears only on `UPDATE_BALANCE`; `duplicate` only when it is true, meaning
this was a replay of a create that already succeeded. `balance_after` and
`quota_after` describe the reported command outcome. In particular, a replayed
balance movement returns the original receipt, not today's balance.

A success is not a ledger revision. Its emission timestamp can be new even
when its effects are already included in a snapshot. Risk uses valid successes
to refresh the named accounts from trading's primary; it neither adds the
reported PnL to its book nor assigns an old absolute balance to it.

Each shape has a parser on the reader's side — `Event.PlaceOrderData`,
`Event.CloseData`, `Event.AccountData` — and each refuses what a reader would
otherwise apply blind: a position with no id to close, no symbol to remove, or a
value of nothing. `balance_change` carries its sign and is deliberately not checked
for being positive, because a close that lost money must still be the record of
that loss.

### Statuses

| Status | Meaning | What a consumer should do |
|---|---|---|
| `OK` | The command committed. | Report the outcome. To decide from current account state, read the trading views. |
| `REJECTED` | Refused by a rule. Replaying cannot make it succeed. | Surface `error_code` to the end user. |
| `FAILED` | Infrastructure failure, after retries. | Retry the command with the **same** ids. |

### Error codes

The whole vocabulary is `wire.Code`, and `Code.Retriable()` is the classification
every reader uses. A code a reader has never seen is permanent by default: dropping
a position that could still be closed is the worse failure.

| Code | Status | Retriable | Meaning |
|---|---|---|---|
| `VALIDATION` | `REJECTED` | no | Malformed payload, bad enum, `FORCE_CLOSE` from a non-risk source, account owned by another user. |
| `UNKNOWN_COMMAND` | dead letter | no | A `command_type` we do not know. Not broadcast: the sender may be newer than we are. |
| `STALE_COMMAND` | `REJECTED` | yes | Older than `CMD_MAX_AGE`. |
| `FUTURE_TIMESTAMP` | `REJECTED` | yes | Timestamp further than `CMD_MAX_SKEW` ahead of our clock. |
| `NO_QUOTE` | `REJECTED` | yes | No price for that symbol yet. |
| `QUOTE_STALE` | `REJECTED` | yes | Price for that symbol older than `QUOTE_MAX_AGE`. |
| `INSUFFICIENT_QUOTA` | `REJECTED` | no | Free margin below the margin this order needs — where "needs" includes every other order this instance is applying for the same account in the same flush (`docs/adr/fxts_trading/0010`). |
| `ACCOUNT_NOT_FOUND` | `REJECTED` | no | No such `account_id`. |
| `ACCOUNT_DELETED` | `REJECTED` | no | The account exists and is `DELETED`. |
| `ACCOUNT_HAS_OPEN_ORDERS` | `REJECTED` | no | A delete refused because positions are open. |
| `ORDER_NOT_OPEN` | `REJECTED` | no | No such order, already closed, or closed by a different `close_id`. |
| `ORDER_CONFLICT` | `REJECTED` | no | `order_id` already exists with different fields, or the order belongs to another account. |
| `INTERNAL` | `FAILED` | yes | Database unavailable, or an infrastructure failure that outlived the executor's retry budget. |

`STALE_COMMAND` and `FUTURE_TIMESTAMP` are retrievable because they describe a
clock disagreement rather than a market or an account: `Code.ClockFault()` says so,
and both are worth shouting about — a process running ahead of the executor has
every command it sends refused while nothing in its metrics looks broken.

### What a consumer must expect

- **Duplicates.** Same `command_id`, same numbers. Dedupe on `command_id`.
- **Missing events.** Publishing a status is attempted once. If it fails, the event
  is dropped and counted — the durable row is the record, so the outcome can always
  be recovered by reading `orders` and `closes` by the ids the commands named
  (`docs/adr/fxts_trading/0008`).
- **`FAILED` then `OK` for one command.** A flush that runs out of its shutdown
  budget answers what it can and does not acknowledge, so the work is redelivered: a
  command can be reported `FAILED`, then reported `OK` when the retry finishes it.
  Treat the last event for a `command_id` as the truth, and reconcile against
  Postgres if that matters.
- **Order per account, not global.** Events are keyed by `account_id`, so one
  account's events arrive in order and two accounts' events interleave freely.
- **Nothing about delivery.** The seam hands a service a `broker.Job` and its
  `Commit`; on Kafka that is a partition's records, on Pulsar one message. A service
  reasons about neither transport, and `membroker` is the in-memory version of the
  same promises for tests.

## Dead letters

A message the executor cannot interpret at all goes to `<topic>.dlq` —
`wire.DLQTopic` is the one spelling — and is acknowledged, because a partition must
never stall on garbage:

- unparseable JSON in the envelope, and
- a `command_type` that is not one of the six.

A business rejection is **not** dead-lettered: it gets an event on `fx.trades`.
Only `fxts_trading` dead-letters, because only the executor decides a message is
unusable; `fxts_risk` and `fxts_gateway` drop what they cannot parse and count it
instead.

The dead letter carries the original payload unchanged, with headers:

| Header | Value |
|---|---|
| `error_code` | `VALIDATION` or `UNKNOWN_COMMAND` |
| `error` | why |
| `source_topic` | the topic it arrived on |

`fx.quotes` is dead-lettered when the message is not valid JSON or has no
timestamp; individual bad entries inside a valid batch are dropped instead.

## Versioning

`schema_version` is 1. Adding a field is backward compatible and does not bump it;
removing a field or changing what one means does. Producers should ignore fields
they do not know, and a reader refuses a version it has never heard of rather than
guessing (`docs/adr/fxts_common/0004`).
