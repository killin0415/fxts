# API

Plain HTTP, JSON both ways. One prefix, `/ws/`, holds the two websockets that deliver
instead of answering. nginx sits in front and terminates TLS; the gateway itself never
reads `X-Forwarded-For` or `X-Forwarded-Proto` — and an upgrade needs a proxy block that
passes it through (`docs/fxts_gateway/PRODUCTION.md`).

Nothing below is reachable on the operational port. `PORT` (default 8080) is the caller's
port and answers every route documented here; `DEBUG_PORT` (default 8084) is the
operator's, and serves only `/healthz` — liveness, `ok` — `/readyz` — `ready`, or
`not ready` while the process drains — `/metrics`, and `/debug/pprof/`
(`docs/adr/fxts_gateway/0011`, `docs/adr/fxts_common/0006`, `docs/adr/fxts_common/0007`). The two share
no router, so asking the caller's port for `/healthz` is an unknown route like any other:

```
HTTP/1.1 404 Not Found
{"error":{"code":"route_not_found","message":"no route matches this request"}}
```

That is deliberate rather than an oversight: an endpoint a caller can reach is an endpoint
a caller can hammer, and what lives on the other port answers questions about this process
rather than about a request.

Timestamps are RFC 3339, and they do not all end the same way — not in the offset, and not
in the digits. Anything built from trading's bigint nanoseconds — every `GET /orders`
timestamp, every frame on both streams — is rendered in UTC with nine fractional digits and
ends in `Z`. A timestamp read from this service's own `timestamptz` columns — a user's
`created_at` and `updated_at`, an account's `created_at` — has the microsecond precision
that column stores and is rendered in the process's own zone, which is `TZ` in its
environment, or the host's when it is unset. The same account, on the same database,
answered `"2026-11-28T03:38:41.604349+08:00"` from a process that inherited this host's
zone and `"2026-11-27T19:38:41.604349Z"` from one run with `TZ=UTC`. The instant is the same
either way, so parse the string rather than assuming a trailing `Z` or nine decimals — and
set `TZ` deliberately in a deployment, because it also decides how the log lines that
explain a request are stamped (`docs/fxts_gateway/DEPLOY.md`).

## Content type

Requests with a body must send `Content-Type: application/json`. A wrong type is
`400 invalid_content_type` rather than a confusing parse failure. Bodies are
capped at 1 MiB, must be a JSON object, and must name at least one field.

Each endpoint accepts exactly the fields it documents. Anything else — a
`role`, a `status`, an `id` — is refused with `400 field_not_allowed`, so a
client cannot ask to be an admin and cannot rewrite a field the server owns.

Every other refusal that can be decided from the request alone — a value's shape,
its length, its spelling, which fields an action may name — is answered before
anything is read, as `422 validation_failed` naming the field: no query, no bcrypt
comparison, no publish (`docs/adr/fxts_gateway/0006`). What needs a lookup comes after, and is
`401`, `403`, `404`, `409` or `429`.

## Authentication

`POST /auth/login` returns a pair:

```json
{
  "access_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "refresh_token": "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9...",
  "token_type": "Bearer",
  "expires_in": 900
}
```

The access token goes in `Authorization: Bearer <access_token>` on every
`/users/me`, `/accounts`, `/orders` and `/ws/` route, and lives for 15 minutes. On the
two `/ws/` routes it is only ever read from the upgrade request — a stream has no later
request to re-check it on, so the connection ends when the token does (`docs/fxts_gateway/PRODUCTION.md`).
The refresh token belongs only to `POST /auth/refresh` and `POST /auth/logout`, in the
JSON body; it is not a bearer token and presenting it as one gets `401 token_invalid`.

Signing keys are separate per token type, so a refresh token can never verify as
an access token even if its claims are rewritten. `docs/fxts_gateway/AUTH.md` has the details.

### Scopes

An access token also carries a `scope` claim, derived from the user's role when the
token is issued and again on every refresh. The account and order endpoints each
require one named scope and refuse a token without it (`403 scope_missing`); the
`/users/me` and `/auth` routes need none, because they act on the caller's own account.
`GET /ws/trades` is guarded by `orders:read` rather than by a fifth scope — it is the
same information the scope already covers, delivered — and `GET /ws/quotes` and
`GET /quotes` check no scope at all while still requiring a token
(`docs/adr/fxts_gateway/0004`, `docs/adr/fxts_gateway/0018`).

| Scope            | Endpoint                            |
| ---------------- | ----------------------------------- |
| `accounts:read`  | `GET /accounts`                     |
| `accounts:write` | `PUT /accounts`                     |
| `orders:read`    | `GET /orders` and `GET /ws/trades`  |
| `orders:write`   | `POST /orders`                      |

Both roles carry all four — `docs/adr/fxts_gateway/0004` explains why an admin gets no extra
reach here.

## Endpoints

### POST /users

Public signup. Anyone can create an account, and the account is always a `user`:
`role` and `status` are not accepted here, and `admin` accounts exist only from
the startup seed.

```json
{"username": "alice", "password": "correct horse battery", "email": "Alice@Example.com"}
```

`201` with the account view, verbatim from a live run on 2026-11-28 in a process running
`TZ=Asia/Shanghai`:

```json
{
  "id": "01a21e8e-4ae5-7606-8b74-be5370e15c0e",
  "username": "alice",
  "email": "Alice@Example.com",
  "role": "user",
  "status": "active",
  "created_at": "2026-11-28T03:49:31.494459+08:00",
  "updated_at": "2026-11-28T03:49:31.494459+08:00"
}
```

Username is normalized to lowercase as it is checked, before the account is looked
up or stored, so `Alice` and `alice` are the same account. Email is stored exactly
as given, and uniqueness compares it lowercased, so `Alice@Example.com` and
`alice@example.com` collide. Passwords are 8 to 72 characters with no complexity
rule — length is the only thing bcrypt actually cares about.

Failures: `422 validation_failed`, `409 duplicate_username`, `409 duplicate_email`.

### POST /auth/login

```json
{"username": "alice", "password": "correct horse battery"}
```

`200` with a token pair. The username is matched case-insensitively. A wrong
username and a wrong password produce the identical `401 invalid_credentials`,
and the server spends the same time on both, so the response cannot confirm
which accounts exist. A missing `username` or `password` field is the different
case, and answers `422 validation_failed`: that is a malformed request, not a
failed guess. A suspended account answers `403 user_suspended`.

Logging in replaces the user's refresh token. The token from an earlier session
stops working: it is not revoked by a call, it simply stops being current.

### POST /auth/refresh

```json
{"refresh_token": "eyJhbGciOi..."}
```

`200` with a new pair. Rotation is compare-and-swap on the stored token id, so
only one of several concurrent refreshes wins; the losers get
`401 refresh_token_invalid` and nothing is revoked. The new refresh token has a
fresh 7 days, which is what keeps an active client logged in indefinitely.

### POST /auth/logout

```json
{"refresh_token": "eyJhbGciOi..."}
```

`204` with no body. It answers `204` whether or not that token is still stored,
so a client can always clean up. The access token is untouched and stays valid
until it expires — logout stops refreshes, not the current session.

### GET /users/me

`200` with the account view, including `status`. A suspended account is still
readable, which is how a client finds out why its writes started failing. The
access token is verified without a database read; loading the row is what
reports a deleted account, and that is `401 user_not_found`.

### PATCH /users/me

Only `username` and `email`, each optional; an omitted field is left alone.
Sending `{}` is `400 empty_body`, and a write on a suspended account is
`403 user_suspended`.

```json
{"username": "bob", "email": "new@example.com"}
```

`200` with the updated view. The `id` never changes, which is why renaming an
account does not invalidate its tokens: claims carry the id, not the username.

### PUT /users/me/password

```json
{"current_password": "correct horse battery", "new_password": "brand new password"}
```

`200` with no body, and no new tokens. The current password is required so a
stolen access token cannot take over an account. A wrong current password is
`401 invalid_credentials`, checked before the new password is even inspected.

A successful change revokes the refresh token. The access token in hand stays
valid for up to 15 minutes, and the next thing a client must do is log in again.
That trade-off is spelled out in `docs/fxts_gateway/AUTH.md`.

### DELETE /users/me

`204` with no body. The account is gone permanently, and its refresh token goes
with it. Suspension does not block deletion: deletion is how a suspended account
gets out.

A user with trading accounts cannot be deleted: `409 accounts_exist`. The binding
table's foreign key is `ON DELETE RESTRICT`, so deleting the user would orphan the
positions those accounts hold, and nothing tells `fxts_trading` about it. Closing the
accounts first is `docs/fxts_gateway/TODO.md`, not this release.

### GET /accounts

`accounts:read`. `200` with every trading account the caller owns, newest first. Two
captures from a live run on 2026-11-28 of the same account, before and after its only order
was closed; the long id is shortened with `…` and nothing else is edited. With something
open — the margin is what that order locks, and `quota` is what is left to commit:

```json
{
  "items": [
    {
      "account_id": "01a21e84-…",
      "alias": "docs3",
      "status": "active",
      "balance": "1000003.3700000000",
      "quota": "999842.4840000000",
      "open_orders": 1,
      "used_margin": "160.8860000000",
      "provisioned": true,
      "created_at": "2026-11-28T03:38:41.604349+08:00"
    }
  ]
}
```

With nothing open — the same account after the close, where the aggregate has no row to
report and this API answers the contract's zero rather than an empty string
(`docs/adr/fxts_gateway/0017`):

```json
{
  "items": [
    {
      "account_id": "01a21e84-…",
      "alias": "docs3",
      "status": "active",
      "balance": "1000009.8800000000",
      "quota": "1000009.8800000000",
      "open_orders": 0,
      "used_margin": "0.0000000000",
      "provisioned": true,
      "created_at": "2026-11-28T03:38:41.604349+08:00"
    }
  ]
}
```

`status` is `active` or `deleted`, and deleted accounts are left out unless
`?include_deleted=true`. There is no pagination: one user has a handful of accounts,
and the list is not a history.

Money is a decimal string at the contract's fixed 10 decimals
(`docs/adr/fxts_common/0005`), never a number. `balance` and `quota` are what trading
holds — quota is what the account may still commit, its balance minus the margin still
locked — while `open_orders` and `used_margin` are aggregated over that account's open
positions, and an account with nothing open reports `0` and `"0.0000000000"`: trading
publishes orders rather than aggregates, so there is no aggregate row to be missing, and
zero margin is the true statement (`docs/adr/fxts_gateway/0017`). When all four are `null` and
`provisioned` is `false`, the gateway owns the binding but `fxts_trading` has not created
the account yet — the binding was written and the `CREATE_ACCOUNT` command has not been
applied, or trading refused it. The account still appears, because the binding and the
alias belong to the caller either way.

`GET /accounts` reads trading's database on every request. If that read fails the
answer is `503 trading_unavailable`; it is never a partial list.

### PUT /accounts

`accounts:write`. Renames one account and nothing else:

```json
{"account_id": "01a202ba-db7d-7422-9a48-72b9239f4ee4", "alias": "Swing trading"}
```

`200` with the account's whole body, in the same shape as one entry above, so the
caller does not need a second request. `alias` is 1 to 40 characters after trimming,
may contain spaces and any script, and may not contain control characters. Case is
kept as typed; uniqueness is per user and case-insensitive, so `Main` and `main`
collide — `409 alias_taken`.

Renaming a deleted account is allowed: an alias is a label, and a label on a closed
account is still useful. Renaming cannot move an account between users, change its
status, or touch its money (`docs/adr/fxts_gateway/0002`), and there is no `POST /accounts` at all
(`docs/adr/fxts_gateway/0001`).

### GET /orders

`orders:read`. One page of the caller's order history, newest first, oldest page last.
Verbatim from a live run on 2026-11-28 — one entry on a page of `limit=1`, so there is a
cursor, and a closed order whose close arrived in the same entry:

```json
{
  "items": [
    {
      "order_id": "01a21e8e-8fae-7939-b5d1-b1742084c847",
      "account_id": "01a21e84-6044-704b-9808-72fb4949b1af",
      "symbol": "GBPUSD",
      "side": "buy",
      "amount": 1000,
      "status": "closed",
      "open_price": "1.6088600000",
      "margin": "160.8860000000",
      "created_at": "2026-11-27T19:49:49.102693468Z",
      "close": {
        "close_id": "01a21e8e-c8ef-7d66-b6fa-3f62ba356ceb",
        "source": "GATEWAY_USER",
        "close_price": "1.6153700000",
        "balance_change": "6.5100000000",
        "created_at": "2026-11-27T19:50:03.759941703Z"
      }
    }
  ],
  "next_cursor": "MTc5NTgwODk4OTEwMjY5MzQ2ODowMWEyMWU4ZS04ZmFlLTc5MzktYjVkMS1iMTc0MjA4NGM4NDc"
}
```

The last page answers `"next_cursor": null` rather than leaving the field out.

`status` is `open` or `closed` — an order the gateway published that trading has not
applied yet has no row here, because there is nothing to report about it. `close` is
`null` while the order is open. `balance_change` is the realized PnL trading credited,
and `source` is who closed it: `GATEWAY_USER`, `GATEWAY_ADMIN`, `RISK_ENGINE` for a
forced close, or `ACCOUNTCTL`.

Query parameters, all optional:

| Parameter     | Meaning                                                       |
| ------------- | ------------------------------------------------------------- |
| `limit`       | Page size, 1 to 200, default 50                               |
| `cursor`      | `next_cursor` from the previous page; opaque                  |
| `status`      | `open` or `closed`                                            |
| `account_id`  | Only this account's orders                                    |
| `symbol`      | Only this symbol, exact and case-sensitive                    |

`next_cursor` is absent on the last page. It is an opaque keyset position over
`(created_at, order_id)`, so a page boundary cannot split two orders written in the
same nanosecond and a page cannot drift as new orders arrive above it. A cursor the
caller mangles or invents is `422 validation_failed`; a client passes it back and
never reads it. A `limit` outside 1 to 200, a `status` that is neither `open` nor
`closed`, a `symbol` in the wrong spelling, and an `account_id` that is not a uuid
are each the same answer naming the parameter — and none of them reaches trading's
database.

Orders on a deleted account are included, unconditionally: order history outlives the
account, and that is the main reason a deleted account keeps its binding.

### POST /orders

`orders:write`. One endpoint, two shapes, picked by `action`:

```json
{"action": "place", "account_id": "01a202ba-…", "symbol": "EURUSD", "side": "buy", "amount": 1000}
{"action": "close", "account_id": "01a202ba-…", "order_id": "01a202c0-…"}
```

`202` with the order's id and a status that means only "queued":

```json
{"order_id": "01a202c0-3f7d-7a11-8b42-1c7d9a55e0f3", "status": "pending"}
```

For a place, `order_id` is minted here and is what to search `GET /orders` with; for a
close it is the order the caller named. `pending` is not a promise: the gateway published
a command and read nothing back in this response, so it cannot know whether
`fxts_trading` will accept it (`docs/adr/fxts_gateway/0003`). The answer arrives somewhere else — a
`GET /ws/trades` socket that is already open receives a `trade_event` naming the same
order with `"status":"rejected"` and an `error_code` (`docs/fxts_gateway/TODO.md` for what a caller
that was never connected can still not ask).

Each action accepts exactly its own fields. A `place` that carries `order_id`, or a
`close` that carries `symbol`, `side` or `amount`, is `422 validation_failed` naming
the field: quietly ignoring a field would leave the caller believing a request the
gateway did not make. `symbol` is 6 to 9 uppercase letters, `side` is `buy` or `sell`,
and `amount` is a positive integer no larger than 1000000000 — the contract's rules
(`fxts_common/wire`, `docs/adr/fxts_common/0005`), checked before the command is published so a
bad order fails with a message instead of landing in a dead-letter queue.

`account_id` must be the caller's own, and for a close `order_id` must be an order on
that account. Both answer `404` — `account_not_found` and `order_not_found` — for
either "not yours" or "does not exist", so ids cannot be enumerated here. A suspended
user is `403 user_suspended`, and more than `ORDER_RATE_PER_USER_PER_SEC` commands in
one second is `429 too_many_requests`. That refusal is the HTTP layer's own: it is
decided after the token is verified and before the body is read, so an over-limit
command is never validated, never read against `fxts_trading`, and never published.

What leaves the gateway is one command envelope, published to `TOPIC_ORDERS` keyed by
`account_id`, with `source` set from the caller's role:

```json
{
  "schema_version": 1,
  "command_id": "01a202e1-…",
  "command_type": "PLACE_ORDER",
  "source": "GATEWAY_USER",
  "timestamp": 1795342502123456789,
  "payload": {
    "user_id": "01a202ba-…",
    "account_id": "01a202ba-…",
    "order_id": "01a202c0-…",
    "symbol": "EURUSD",
    "side": "BUY",
    "amount": 1000
  }
}
```

`command_id` is a fresh UUIDv7 per publish attempt, is never stored, and is never sent
to the caller. The message key is `account_id`, which is what keeps one account's
commands in order on one partition — the same rule `fxts_trading`'s consumers rely on.
The envelope itself is the shared module's type rather than a shape this service
declares (`fxts_common/wire`, `docs/adr/fxts_common/0004`). A close sends the same
envelope with `command_type: "CLOSE_ORDER"` and a payload of `user_id`, `account_id`,
`close_id` and `order_id`, where `close_id` is minted here.

`timestamp` is nanoseconds on this host's clock, and `fxts_trading` refuses a command
older than `CMD_MAX_AGE` (30s) or stamped more than `CMD_MAX_SKEW` (5s) ahead, so a
gateway with a drifting clock has its commands rejected in the other service rather
than here. NTP is part of the deployment, not a nicety.

Because the gateway publishes at most once and trading executes at least once, a
client that never received the `202` cannot retry safely: it never learned the
`order_id`, so publishing again places a second order.

### GET /quotes

A valid access token, and **no scope** — `GET /ws/quotes`' rule, for the same reason: a
quote belongs to nobody, so there is nothing to scope.

One answer, in symbol order, from the same buffer the quote stream reads:

```json
{"items": [
  {"symbol": "AUDUSD", "ask": "2.0648700000", "bid": "2.0640500000", "timestamp": "2026-11-29T14:14:08.775611157Z"},
  {"symbol": "EURGBP", "ask": "1.7908100000", "bid": "1.7900900000", "timestamp": "2026-11-29T14:14:08.775611157Z"},
  {"symbol": "EURUSD", "ask": "1.4895100000", "bid": "1.4889200000", "timestamp": "2026-11-29T14:14:08.775611157Z"}, …]}
```

Recorded from the local stack (`deploy/local`) on 2026-11-29 with `cmd/loadgen -quotes-only`
publishing eight symbols; long entries are cut short and nothing else is edited.

This endpoint exists because **a page cannot reach the socket**. `GET /ws/quotes` takes
its token in the `Authorization` header of the upgrade request and nowhere else, and a
browser's `WebSocket` cannot set that header; the alternatives are a token in a query
parameter, which lands in access logs, or one in a subprotocol, which the server would
have to echo back (`docs/fxts_gateway/AUTH.md`). A page polls this instead, and `docs/adr/fxts_gateway/0018`
records why nothing about the stream had to change to accommodate it.

The entries are the same objects the stream's opening `quote_snapshot` frame carries —
same freshness window, same order, same text prices — so the page that polls and a
service that connects cannot disagree about a price. `timestamp` is the batch's own
instant, which is how a caller tells a moving market from one that stopped: a symbol
older than `WS_QUOTE_MAX_AGE` (default 1s) is absent rather than answered at its last
known value, exactly as the stream leaves it out. An empty `items` array is a normal
answer and means no batch has arrived inside the window; `cmd/loadgen` is the only
thing in this repository that publishes `fx.quotes`.

`Cache-Control: no-store` is set on every answer: a snapshot is a second old and changes
a second later, so a proxy or a browser that held one would show a market that has moved.

A poll is not free at the broker — it is free there and costs a mutex and a slice copy
here, which is why nothing was added to the limiter: an endpoint that reads no database
and publishes nothing cannot cost a caller more than one request per second costs them.

## Live streams

Two endpoints deliver instead of answering: `GET /ws/trades` and `GET /ws/quotes`. Both
are websockets, both require the access token, and both are one-way — anything a client
sends after the upgrade is ignored, up to 4 KiB, and crossing that closes the socket at
`1009`. Nothing here is a request body or a query parameter: the streams carry events,
not commands, and `POST /orders` stays the only way to place one.

The token is the `Authorization: Bearer <access_token>` header **of the upgrade request**
and nowhere else. There is no token in a query parameter, because a URL lands in nginx
access logs, and no first-frame handshake, because a stream that has not been
authenticated has already been opened. A browser's `WebSocket` cannot set that header, so
these two endpoints are for services and clients that control their own request headers —
not for pages, which read prices from `GET /quotes` instead
(`docs/fxts_gateway/AUTH.md`, `docs/adr/fxts_gateway/0008`, `docs/adr/fxts_gateway/0018`).
What a page cannot get from either socket — its order confirmations — it polls from
`GET /orders` (`docs/fxts_gateway/DEPLOY.md`).

A refusal before the upgrade is the same JSON envelope as every other endpoint: an
upgrade that is refused answers a status, not a `101` that then streams nothing. Once the
socket exists, a refusal is a close code, and sometimes a `status` frame first.

| Before the upgrade             | Answer                                       |
| ------------------------------ | -------------------------------------------- |
| no token                       | `401 missing_authorization`                  |
| expired or bad token           | `401 token_expired` / `token_invalid`        |
| `/ws/trades` without scope     | `403 scope_missing`                          |
| suspended user                 | `403 user_suspended`                         |
| a plain `GET`, not an upgrade  | `400 websocket_upgrade_required`             |
| this gateway is leaving        | `503 gateway_shutting_down`                  |
| no stream slots left           | `503 stream_limit`                           |
| every trade stream for a user  | `429 too_many_streams`                       |

The last two additionally carry `Retry-After: 1`. Both say this instance is full rather
than that the request was wrong, and one second is the only honest answer to "when can I
connect"; `503 gateway_shutting_down` carries none, because a different instance may take
the socket immediately.

### Frames

Every frame names itself, so a caller never has to remember which endpoint it opened:

| `type`           | Sent on       | When                                                       |
| ---------------- | ------------- | ---------------------------------------------------------- |
| `trade_event`    | `/ws/trades`  | trading answered one of your accounts' order commands      |
| `quote_batch`    | `/ws/quotes`  | one `fx.quotes` message, as it arrived                     |
| `quote_snapshot` | `/ws/quotes`  | once, as the connection opens                              |
| `status`         | both          | something changed about the stream, not about the market   |

Timestamps are RFC 3339 with nanoseconds, in UTC. Money — `order_quote`, `margin`,
`close_quote`, `balance_change`, `margin_returned`, `balance_after`, `quota_after`,
`ask`, `bid` — is a JSON **string**, never a number: a JSON float would re-round it, and
this API never does that to money (`docs/adr/fxts_common/0005`). The two stream
spellings differ on purpose. A trade event's money is this edge's rendering of the exact
decimal the contract's parser produced, at the contract's fixed 10 decimals, so a
producer that wrote `1.23` crosses as `"1.2300000000"`. A quote's `ask` and `bid` keep
the producer's own text instead, so `1.0840` crosses as `"1.0840"` rather than as this
gateway's rounding of a price it did not set (`docs/adr/fxts_gateway/0012`).

### GET /ws/trades

`orders:read` — the same scope `GET /orders` asks for, because this is the same
information delivered rather than polled.

You receive the trade events of the accounts bound to your user, and no other. Which
accounts those are is read once, when the upgrade happens; nothing can unbind an account
today (`DELETE /users/me` answers `409 accounts_exist`), so that set cannot go stale while
the connection lives. A user with no bound accounts connects and streams nothing: that is
the honest answer about a user with nothing of theirs in the topic, not an error.

Only order commands are streamed — `place_order`, `close_order`, `force_close`. An account
command is not a trade, and `GET /accounts` is already the answer about an account.

Three frames from a live run on 2026-11-28, with `fxts_trading`'s `cmd/loadgen` producing
quotes: one place that took effect, the close of that same order, and a place trading
refused. Long ids are shortened with `…`; nothing else is edited:

```json
{"type": "trade_event", "account_id": "01a21e84-…", "command_type": "place_order",
 "timestamp": "2026-11-27T19:40:07.949790401Z", "status": "ok",
 "data": {"order_id": "01a21e85-ac10-…", "symbol": "EURUSD", "side": "buy", "amount": 1000,
          "order_quote": "2.5934600000", "margin": "259.3460000000"}}
```

A close carries the money that came back, and `balance_after` and `quota_after` only when
trading read them. `close_id` is the close's own id, not the order's:

```json
{"type": "trade_event", "account_id": "01a21e84-…", "command_type": "close_order",
 "timestamp": "2026-11-27T19:40:13.309674497Z", "status": "ok",
 "data": {"close_id": "01a21e85-bfcb-…", "order_id": "01a21e85-ac10-…", "symbol": "EURUSD",
          "close_quote": "2.5968300000", "balance_change": "3.3700000000",
          "margin_returned": "259.3460000000", "balance_after": "1000003.3700000000",
          "quota_after": "1000003.3700000000"}}
```

```json
{"type": "trade_event", "account_id": "01a21e84-…", "command_type": "place_order",
 "timestamp": "2026-11-27T19:39:21.590135474Z", "status": "rejected",
 "error_code": "quote_stale",
 "error": "QUOTE_STALE: quote for EURUSD is 7m46.053s old"}
```

That last one is what a producer that stopped publishing looks like from a socket: trading
answers with the quote it no longer trusts, and the refusal is a frame rather than a
`503` on the request that published the command (`docs/adr/fxts_gateway/0003`).

`status` is `ok`, `rejected` or `failed`:

| `status`   | Means                                                             |
| ---------- | ----------------------------------------------------------------- |
| `ok`       | the command took effect — not that a position is gone             |
| `rejected` | trading refused it; `error_code` says why in this API's spelling, `error` in trading's words |
| `failed`   | trading could not process it; `error` is fixed text, `error_code` names the cause |

`error_code` is present whenever trading gave one, lowercased into this API's spelling
(`QUOTE_STALE` becomes `quote_stale`, as above). A rejection's `error` is trading's own
sentence, passed through unchanged — which means it repeats the uppercase code inside the
prose, because that sentence is a message rather than an enum. A failure's `error` is the
fixed `"the order could not be processed"`, because what trading returns there is a database
or broker error from another service: it is logged here rather than sent to you.

There is no `command_id` and no `source` on a frame. The first is the wire's idempotency
key and the second is a provenance claim about another service; you match an event to your
own request with `order_id` or `close_id`, which is the only key you were ever given.

A place that was refused carries no `data`: there is no order to describe. `balance_after`
and `quota_after` are absent when trading did not read them — an empty string would read as
a money value of zero.

The connection ends when the access token that opened it expires. That is not a timeout
and not an error: a stream cannot outlive the session that authorized it, so the socket
answers `{"type": "status", "reason": "token_expired", "stream": "trades"}` and closes at
`1000`. Refresh and reconnect is the next move, and the events that were queued before the
token went out are sent first.

`WS_TRADES_MAX_PER_USER` (default 4) is how many trade streams one user may have open on
this instance; above that the upgrade is `429 too_many_streams`.

**This stream is live only.** A message you were not connected for is gone: there is no
replay, no catch-up, and nothing is stored (`docs/adr/fxts_gateway/0008`). Read the past from
`GET /orders`, which is trading's view and was always the record. A caller that never
connects still cannot tell a refusal from a dropped command — which is what `pending`
meant before this endpoint existed.

### GET /ws/quotes

A valid access token, and **no scope**: a quote belongs to nobody, so there is nothing to
scope. A token is still required, because an anonymous broadcast is a free firehose anyone
can point at a market. `GET /quotes` answers this same buffer as one body, which is how a
page reaches it (`docs/adr/fxts_gateway/0018`).

Every connection receives every batch — the same rule as `fxts_trading`'s own quote
consumer, where one instance's batch is not another's to skip (`docs/adr/fxts_gateway/0007`).

Two frames from a local run on 2026-11-28 where `fxts_trading`'s `cmd/loadgen` was publishing
eight symbols; long entries are cut short and nothing else is edited:

```json
{"type": "quote_snapshot", "quotes": [
  {"symbol": "AUDUSD", "ask": "2.7417700000", "bid": "2.7406700000", "timestamp": "2026-11-27T19:31:26.936851232Z"},
  {"symbol": "EURUSD", "ask": "1.3565600000", "bid": "1.3560100000", "timestamp": "2026-11-27T19:31:26.936851232Z"}, …]}
```

```json
{"type": "quote_batch", "timestamp": "2026-11-27T19:31:27.13600567Z", "quotes": [
  {"symbol": "EURUSD", "ask": "1.3567100000", "bid": "1.3561700000"},
  {"symbol": "GBPUSD", "ask": "2.1463700000", "bid": "2.1455100000"}, …]}
```

The prices are ten decimals because that is what the producer sent and this edge forwards its
text rather than its own rendering (`docs/adr/fxts_gateway/0012`).

The snapshot is the first frame, and it is what saves a caller from waiting a whole batch
interval to learn the current price. Each entry carries its own timestamp, because the
symbols of a snapshot have usually come from different batches — a producer that quotes
them all in one message stamps them alike, as the frame above does. A symbol older than
`WS_QUOTE_MAX_AGE` (default 1s) is left out rather than shown: a connection opened during
an outage gets the symbols the next batch will price, not a week of prices it might
mistake for the market. An empty `quotes` array is therefore a normal first frame —
nothing in `fxts_trading` publishes `fx.quotes` except its own `cmd/loadgen`.

A batch is broadcast as it arrived, after the checks the shared contract makes before it
reaches this process: a symbol that is not 6 to 9 uppercase letters is dropped, as is a price
that is not a positive decimal — spelled as JSON text or as a number, both accepted, with
`null` refused rather than read as zero (`fxts_common/wire`). A batch with no usable quote left
in it is refused outright rather than broadcast as an empty snapshot: a producer that renamed a
field looks like a broken producer, not like a market that went quiet
(`docs/adr/fxts_common/0005`). A symbol named twice in one batch keeps its first entry, which
is this edge's own rule rather than the contract's, because a contract that deduped silently
would hide a producer quoting one symbol twice (`docs/adr/fxts_gateway/0012`). A batch stamped more than
`WS_QUOTE_MAX_SKEW` (default 5s) ahead of this process is neither broadcast nor kept — that is
a producer's clock being wrong, not a price. Each of those refusals is one `WARN` and one
`fxts_gateway_messages_refused_total{topic="fx.quotes"}` (`docs/adr/fxts_gateway/0013`).

Nothing here is a source of truth. The snapshot is a broadcast buffer that is allowed to be
wrong for as long as the next batch takes to arrive; the record of what a price was stays
in trading (`docs/adr/fxts_gateway/0002`).

### What a `status` frame says

```json
{"type": "status", "reason": "stream_paused", "stream": "quotes"}
```

| `reason`          | When                                                                      | Then                                    |
| ----------------- | ------------------------------------------------------------------------- | --------------------------------------- |
| `token_expired`   | the access token that opened this stream reached its `exp`                 | closed at `1000`                         |
| `stream_paused`   | this instance stopped reading the topic — the broker, not the market       | the socket stays open                    |
| `stream_resumed`  | it is reading again                                                        | frames resume, older ones were lost      |

A broker outage does not close your socket. Re-authenticating and re-choosing accounts for
an outage that lasts one retry would punish a caller for something it cannot act on, so the
stream says `stream_paused`, keeps its slot, and says `stream_resumed` when the consumer is
back. Events published while it was paused are not replayed — a gap, stated rather than
hidden. A `status` frame is the only frame of this shape, and a caller that ignores
unknown `type` values keeps working when a fourth one is added.

### From trading's wire to this API

The topics are the contract's dialect — uppercase enums, nanoseconds, money as strings,
`schema_version`, `command_id`, `source` (`docs/fxts_common/MESSAGES.md`). This API is not that
dialect, and the translation happens here rather than asking every caller to do it
(`docs/adr/fxts_gateway/0006`, `docs/adr/fxts_gateway/0012`):

| On `fx.trades`          | In a `trade_event` frame                                     |
| ----------------------- | ------------------------------------------------------------- |
| `status: "OK"`          | `status: "ok"` — and never "filled" or "closed"               |
| `command_type: "PLACE_ORDER"` | `command_type: "place_order"`                          |
| `error_code: "INSUFFICIENT_QUOTA"` | `error_code: "insufficient_quota"`           |
| `data.side: "BUY"`      | `data.side: "buy"`                                            |
| `timestamp: 1795342502123456789` | `timestamp: "2026-11-27T09:15:02.123456789Z"`    |
| `error` on a `FAILED`   | `error: "the order could not be processed"`; the real text is logged |
| `command_id`            | absent — used only to quiet an exact duplicate                |
| `source`, `schema_version` | absent — another service's provenance and version claim    |
| `data` field names      | unchanged: `order_id`, `close_id`, `order_quote`, `margin`, … |

`fx.quotes` prices cross as strings taken from the message's own text, never parsed as a float,
so `1.0840` arrives as `"1.0840"` and not `1.084`.

What refuses a message is decided in two places. The contract does the structural part — JSON,
a `schema_version` this family has not reached, a `command_type` or `status` it has never heard
of, an id that is not a uuid — and it refuses outright rather than guessing at a newer shape
(`docs/adr/fxts_common/0004`). This edge adds the two things only a stream has to know: that an
account command is not a trade, and that an event naming no account has no connection to be
sent to (`docs/adr/fxts_gateway/0012`). Every refusal is one `WARN` and one counted message, never a closed
socket — `docs/fxts_gateway/DEPLOY.md`, "Consuming the two live streams", has both lines and what their
counts mean.

## Errors

Every failure, including the `404` and `405` produced by the router itself, uses
one envelope:

```json
{"error": {"code": "route_not_found", "message": "no route matches this request"}}
```

| Status | Code                         | Means                                                            |
| ------ | ---------------------------- | ---------------------------------------------------------------- |
| `400`  | `invalid_content_type`       | `Content-Type` is not `application/json`                         |
| `400`  | `malformed_json`             | Body is not a JSON object, is over 1 MiB, or has the wrong shape |
| `400`  | `empty_body`                 | Body, or the set of fields in it, is empty                       |
| `400`  | `field_not_allowed`          | A field this endpoint does not accept                            |
| `400`  | `websocket_upgrade_required` | The route is a websocket and this request is not an upgrade      |
| `401`  | `missing_authorization`      | No `Authorization: Bearer <token>` header                        |
| `401`  | `token_invalid`              | Bad signature, unknown algorithm, or the wrong token type        |
| `401`  | `token_expired`              | The token's `exp` has passed                                     |
| `401`  | `invalid_credentials`        | Wrong username or wrong password                                 |
| `401`  | `refresh_token_invalid`      | A refresh token that is not the user's current one               |
| `401`  | `user_not_found`             | A valid token pointing at an account that no longer exists       |
| `403`  | `user_suspended`             | The account exists but writes are blocked                        |
| `403`  | `scope_missing`              | The token does not carry the scope the endpoint needs            |
| `404`  | `route_not_found`            | No route matches this path                                       |
| `404`  | `account_not_found`          | No account of yours matches that id                              |
| `404`  | `order_not_found`            | No order of yours matches that id                                |
| `405`  | `method_not_allowed`         | The path exists but not for this method; `Allow` lists them      |
| `409`  | `duplicate_username`         | Username already taken                                           |
| `409`  | `duplicate_email`            | Email already taken, comparing lowercased                        |
| `409`  | `alias_taken`                | Another of your accounts already answers to that alias           |
| `409`  | `accounts_exist`             | `DELETE /users/me` while accounts are still bound                |
| `409`  | `account_bound`              | That id is already bound — `cmd/accountctl` only                 |
| `422`  | `validation_failed`          | A field failed its rule; the message names it, nothing was read  |
| `429`  | `too_many_requests`          | Over `ORDER_RATE_PER_USER_PER_SEC` a second; nothing published   |
| `429`  | `too_many_streams`           | Over `WS_TRADES_MAX_PER_USER` trade streams for this user here   |
| `500`  | `internal_error`             | Something the client cannot act on; the detail goes to logs      |
| `503`  | `trading_unavailable`        | `fxts_trading`'s database could not be read                      |
| `503`  | `order_publish_failed`       | The order command could not be published                         |
| `503`  | `stream_limit`               | Over `WS_MAX_CONNECTIONS` open streams on this instance          |
| `503`  | `gateway_shutting_down`      | This instance is leaving; another one can take the stream        |

`404` is deliberately the same answer for "not yours" and "does not exist" on the
account and order endpoints, which is what keeps `account_id` and `order_id`
unenumerable (`docs/adr/fxts_gateway/0002`).

One code in that table cannot be reached over HTTP: `account_bound`, an account id
already bound to someone else, is only ever reported by `cmd/accountctl`.

No handler registers `HEAD`, and none needs to: `net/http.ServeMux` matches a `HEAD`
request against a `GET` pattern, so every `GET` route answers it with the same status
and headers, including the `Content-Length` the body would have had, and lists `HEAD`
in the `Allow` of a `405`. Nothing sets `ETag` or `Last-Modified`, so no request here
is ever conditional.

A `500` never repeats the underlying failure in the response. Database errors,
constraint names, and driver messages are logged, not sent.

## Curl recipes

```bash
API=http://127.0.0.1:8080

curl -s -X POST $API/users \
  -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery","email":"alice@example.com"}'

PAIR=$(curl -s -X POST $API/auth/login -H 'Content-Type: application/json' \
  -d '{"username":"alice","password":"correct horse battery"}')
ACC=$(jq -r .access_token <<<"$PAIR")
RF=$(jq -r .refresh_token <<<"$PAIR")

curl -s -H "Authorization: Bearer $ACC" $API/users/me
curl -s -X PATCH $API/users/me -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' -d '{"email":"new@example.com"}'
curl -s -X POST $API/auth/refresh -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X POST $API/auth/logout -H 'Content-Type: application/json' \
  -d "{\"refresh_token\":\"$RF\"}"
curl -s -X DELETE -H "Authorization: Bearer $ACC" $API/users/me
```

Trading needs an account before any order can be placed, and there is no endpoint for
it (`docs/adr/fxts_gateway/0001`): `cmd/accountctl` runs as the operator, with the same environment
as the server.

```bash
set -a; . ./.env; set +a
go run ./cmd/accountctl -username alice -alias "Main account"

ACCT=$(curl -s -H "Authorization: Bearer $ACC" $API/accounts | jq -r '.items[0].account_id')

curl -s -H "Authorization: Bearer $ACC" $API/accounts
curl -s -X PUT $API/accounts -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' \
  -d "{\"account_id\":\"$ACCT\",\"alias\":\"Swing trading\"}"

BODY=$(printf '{"action":"place","account_id":"%s","symbol":"EURUSD","side":"buy","amount":1000}' "$ACCT")
ORDER=$(curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' -d "$BODY")
OID=$(jq -r .order_id <<<"$ORDER")

curl -s -H "Authorization: Bearer $ACC" "$API/orders?status=open&limit=20"
curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
  -H 'Content-Type: application/json' \
  -d "{\"action\":\"close\",\"account_id\":\"$ACCT\",\"order_id\":\"$OID\"}"
```

`cmd/accountctl` takes `-username` or `-user` (an id), `-alias`, and an optional
`-balance`, and reads the same environment as the server. Ordinary provisioning
rejects duplicate aliases. For repeatable bootstrap or recovery, add `-ensure`:
it reuses the binding for that user and case-insensitive alias, and sends nothing
if trading already has that account. If publishing failed or trading has not yet
created the row, it retries `CREATE_ACCOUNT` with the same account ID. Supply the
**original seed balance** on retries; the gateway does not store that amount.
An in-flight create may be delivered twice, but trading creates the ID only once.
This is not a top-up, and it does not reactivate a deleted account. An operator
who renames the bootstrap alias has changed the identity the next run looks up.

The close is answered by
`GET /orders`, where that order turns up with a `close` once trading has applied it —
not by `POST /orders`, which only ever says `pending`.

The two streams need a client that speaks websocket frames — curl has no websocket
support in most builds, and even with it the upgrade is not something `-H 'Upgrade: …'`
becomes. What curl *can* show is every refusal, which arrives as an ordinary envelope:

```bash
curl -s -i $API/ws/trades | head -1                              # HTTP/1.1 401
curl -s -i -H "Authorization: Bearer $ACC" $API/ws/trades | head -1
# HTTP/1.1 400 — a plain GET is not an upgrade, so it is `websocket_upgrade_required`
```

Prices for a caller that cannot open a socket — a page, a shell script, a health check —
are one `curl` away, and a second poll a second later answers different numbers:

```bash
curl -s -H "Authorization: Bearer $ACC" $API/quotes | jq -r '.items[] | "\(.symbol) \(.bid) \(.ask)"'
```

`websocat`, or any client that sets request headers, is how you see the frames
themselves — the token is a header, so a browser's `WebSocket` cannot do this:

```bash
websocat -H "Authorization: Bearer $ACC" $API/ws/quotes

# and the answer to your own close, arriving instead of being polled
( sleep 1
  curl -s -X POST $API/orders -H "Authorization: Bearer $ACC" \
    -H 'Content-Type: application/json' \
    -d "{\"action\":\"close\",\"account_id\":\"$ACCT\",\"order_id\":\"$OID\"}" >/dev/null
) &
websocat -H "Authorization: Bearer $ACC" $API/ws/trades
```

A trade stream also ends by itself about fifteen minutes after it opened, when the token
that opened it expires: the last frame is `{"type":"status","reason":"token_expired"}` and
the close is `1000`. Refresh, then reconnect.

Every value above is the local shape, and one of them is a one-time setup rather
than a variable: the read-only role behind `TRADING_DATABASE_URL`, the topics these
commands are published to, and what changes when both databases live elsewhere, are
`docs/fxts_gateway/DEPLOY.md`.
