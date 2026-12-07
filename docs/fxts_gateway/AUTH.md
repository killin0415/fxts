# Authentication

Two tokens per session, both HMAC-signed (HS256), both carrying the same
`user_id`, and the access token also carrying the scopes it was issued with:

| Token   | TTL     | Sent as                              | Verified against    |
| ------- | ------- | ------------------------------------ | ------------------- |
| access  | 15 min  | `Authorization: Bearer <token>`      | `JWT_KEY`           |
| refresh | 7 days  | `{"refresh_token": ...}` in the body | `JWT_REFRESH_KEY`   |

Separate signing keys are the point of the design: an access token cannot verify
as a refresh token, and rewriting the `token_type` claim of one does not help
either way, because only the matching key can produce a valid signature.
Everything below is enforced in `internal/service/auth.go` — except what a login
body has to name, which the endpoint refuses before the service is called.

## Claims

```json
{
  "user_id": "01a202ba-db7d-7422-9a48-72b9239f4ee4",
  "token_type": "access",
  "scope": ["orders:read", "orders:write", "accounts:read", "accounts:write"],
  "exp": 1795342502,
  "iat": 1795341602
}
```

Refresh tokens add `jti`, a random 128-bit id in hex. `iat` and `exp` are both
required — a token with no expiry is rejected even when the signature is valid —
and one second of leeway absorbs clock drift between this service and its
clients.

`user_id` is a UUIDv7 id that never changes. A username rename therefore leaves
issued tokens valid, and a token cannot be pointed at another account.

## Scopes

An access token carries a `scope` claim listing what it may do. It is derived from
`users.role`, in `model.ScopesForRole`, at the two moments the gateway reads that
row: `POST /auth/login` and `POST /auth/refresh`. Both roles get the same four
scopes, because an admin's extra reach is not a permission here — it is the
`source` written on a published command, decided from the row at publish time
(`docs/adr/fxts_gateway/0004`).

| Scope            | Grants                                        |
| ---------------- | --------------------------------------------- |
| `orders:read`    | `GET /orders` and `GET /ws/trades`            |
| `orders:write`   | `POST /orders`                                |
| `accounts:read`  | `GET /accounts`                               |
| `accounts:write` | `PUT /accounts`                               |

Each endpoint names one scope and checks it before doing anything else; a token
without it answers `403 scope_missing`, and the service is never called. An
unrecognized role gets no scopes at all rather than a default set, so a future
role cannot inherit access by being spelled newly.

`GET /ws/trades` is guarded by `orders:read` rather than by a fifth scope: it
delivers the same information `GET /orders` reads, so a scope that already covers
reading an order covers hearing about it. A fifth scope would mean every client had
to ask for a new one to get a socket that says nothing `GET /orders` does not
already answer (`docs/adr/fxts_gateway/0007`). `GET /ws/quotes` checks no scope at all, and still
requires a token — a quote belongs to nobody, so there is nothing to scope, while an
anonymous broadcast is a free firehose anyone can point at a market. `GET /quotes` is
the same rule on the same buffer, in the one shape a page can ask for
(`docs/adr/fxts_gateway/0018`).

The `/users/me` and `/auth` routes need no scope. They act on the caller's own
account, which is what a valid token already proves, and gating a password change
behind a scope would only make the token that leaked more interesting.

A scope claim is a record of what the token was promised at issue time, not a
live permission: an unrecognized scope, a revoked one, or a scope a demotion
should have removed cannot be checked without reading the database on every
request. What actually catches a demotion is refresh re-deriving the claim, and
what catches a suspension is the row the write path loads. Revoking a live
access token is in `docs/fxts_gateway/TODO.md`.

## Verifying an access token

Verification reads nothing from the database. It checks the signature against
`JWT_KEY`, the algorithm against a one-entry allowlist of `HS256` (so `alg: none`
and attacker-chosen algorithms fail), `token_type == "access"`, `exp`, `iat`, and
a non-zero `user_id`. It returns the user id together with the token's `scope`
claim, and the endpoints decide what to do with it: `GET /users/me` ignores the
scopes, `POST /orders` requires `orders:write`.

What follows from not reading the database:

- An account deleted mid-session keeps a working token for up to 15 minutes. The
  handler loads the row right after verification, so the request fails with
  `401 user_not_found` — the token is accepted, the answer is not.
- A suspended account still reads its own record, because `GET /users/me` is a
  read. Writes answer `403 user_suspended`, including `POST /orders`, which loads
  the user row through the binding join before it publishes anything.
- Changing a password cannot invalidate the access token that was already issued,
  and neither can logout. There is no revocation list to consult on the hot path.

That is the accepted trade-off, and the trading endpoints made it heavier: a
stolen token with `orders:write` can publish commands that move money on its own
accounts for up to 15 minutes. What bounds it is everything else in the path —
the token can only name accounts its user owns, `ORDER_RATE_PER_USER_PER_SEC`
caps the rate, the command cannot survive a suspension it did not have at issue
time, and the password change removes the refresh token that would extend the
session. Scopes are why a token that leaked without them cannot place an order at
all.

## A token that opens a stream

The two `/ws/` routes verify the same access token as every other route, from the
`Authorization` header of the **upgrade request**, through
`service.Auth.VerifyStreamToken` — which is `VerifyAccessToken` with the expiry returned
alongside the user id and scopes, because a stream needs to know when to end.

That header is the only place a stream token is read. There is no token in a query
parameter, because a URL lands in nginx access logs and in a browser's history; there
is no first-frame handshake, because a socket that has not been authenticated has
already been opened; and there is no re-read later, because there is no later request.
A browser's `WebSocket` constructor cannot set a request header, which is a deliberate
limit rather than a gap: these two endpoints are for services and clients that own
their own headers. A page that wants a stream's content needs something in front of it
that holds the token and opens the socket on its behalf — which this release still does
not build, and `docs/fxts_gateway/TODO.md` does not promise. What it does build is the
answer those two sockets would have opened with: `GET /quotes` for prices, answered as
one body from the same buffer with the same freshness window, and `GET /orders` for the
events a trade stream delivers (`docs/adr/fxts_gateway/0018`). Neither is a stream, and
neither needs a token anywhere but a header — a query parameter would land in nginx
access logs, which is the reason this section refuses one.

What follows from the token being read once:

- **The connection ends with the token.** A timer fires at the token's `exp`, the
  frames already queued are written, and the socket answers
  `{"type":"status","reason":"token_expired"}` and closes at `1000`. A stream cannot
  outlive the session that authorized it, so the bound on a leaked token stays fifteen
  minutes rather than becoming however long a socket was allowed to stay open.
  Refresh and reconnect is the client's next move.
- **A suspension catches a stream at its upgrade and not afterwards.** The user row is
  loaded once, the same way every write path loads it, so a user suspended after
  connecting keeps streaming until their token expires. Nothing can unbind an account
  in this release, so the accounts a connection was opened for cannot go stale either.
  Both are stated in `docs/adr/fxts_gateway/0008` rather than papered over: revoking a live token is
  in `docs/fxts_gateway/TODO.md`, and it is the change that would make these two rules stricter.
- **Which accounts a connection sees is decided at the upgrade.** The binding join is
  read once and the answer is held for the life of the socket; every event is then
  filtered against it, so an event for an account another user owns is not delivered to
  this one. A user with no bound accounts gets an open socket that streams nothing.

The 15-minute window described above now also lets a stolen token *listen*: for its
lifetime it can hear its own user's order events and every quote batch. Nothing about
that is a new kind of access — `GET /orders` already reads the same events and quotes are
public to any token, and `GET /quotes` lets a holder poll them without keeping a socket
open at all — but it is a leak that keeps working while the socket stays open, which is
why the socket ends with the token instead of with a timeout.

## Refresh tokens

`refresh_tokens` holds at most one row per user, enforced by a unique constraint
on `user_id`. Two consequences:

- **A login evicts the previous session.** Storing a new token is an upsert on
  that user, so the older row is replaced. The old token is not revoked by a
  call; it simply stops being current, and using it answers
  `401 refresh_token_invalid`.
- **Rotation is a conditional update.** The row must still contain the presented
  token ID for this user. Only one concurrent rotation can replace it; the others
  get `401 refresh_token_invalid`.
- **Password changes are atomic.** The gateway locks the user, confirms the hash
  it verified is still current, updates the password, and removes the refresh row
  in one transaction. Failure leaves both untouched. Login cannot issue a new
  refresh token against an obsolete password. Already-issued access tokens still
  expire on their normal schedule.

A rotated refresh token gets a fresh 7 days, so a client that keeps refreshing
stays signed in indefinitely, and a client that stops is locked out after a week.

Refresh is also where a token's scopes change. It loads the user row before it
rotates anything, which does two things: the new access token gets `scope` derived
from the role as it is now, so a demotion or a new role reaches the caller within
one access-token lifetime; and a user suspended since their last login is refused
with `403 user_suspended` **before** the swap, leaving their refresh token current.
Rotating a suspended user's token would hand out a fresh access token to an account
the gateway has just decided may not write, and revoking it as well would make a
suspension impossible to lift without a login.

Rows whose token has expired are deleted by a background purge every
`TOKEN_SWEEP_INTERVAL`. That is housekeeping only: verification never consults
the row's `expires_at`, and the purge waits five seconds past expiry so it cannot
delete the row under a token that is still refreshable. `docs/fxts_gateway/DATABASE.md` has
the statement.

Only the `jti` is stored, never the refresh token itself. A database leak
therefore does not hand over usable tokens.

## Stale tokens, and what is deliberately not detected

Presenting an old, already-rotated refresh token is answered as invalid and
revokes nothing. That is a decision, not an oversight: with one token per user,
"this token was rotated" is equally consistent with a client that lost a
response, a retry, and a stolen token being replayed. Revoking the whole session
on the first mismatch would lock out a user whose client retried. The attempt is
logged at `warn` with the user id, and the `jti` is deliberately left out of the
log line so the logs cannot become a source of live tokens.

Replay detection with token families, and any form of blanket revocation, are
listed in `docs/fxts_gateway/TODO.md` rather than half-built here.

## Logout

`POST /auth/logout` deletes the presented token's row. It answers `204` whether
or not a matching row existed, so a client that lost its token, or logged out
twice, or logged in again in between still gets a clean answer. The access token
is unaffected: logout stops refreshes, not the session in hand.

## Passwords

bcrypt at the default cost, which is the third of the three costs a reasonable
server can afford per request and the only knob that matters here. Passwords are
8 to 72 characters with no complexity rules: bcrypt truncates at 72 bytes, so
longer input is rejected rather than silently shortened, and length is the only
strength a password rule can actually enforce.

Login for an unknown username still runs a bcrypt comparison against a fixed
dummy hash, so a missing account and a wrong password take the same time. Both
answer `401 invalid_credentials` with the same message. There is no "user not
found" on the login path: the endpoint cannot confirm which accounts exist.

Changing a password requires the current one, verified against the stored hash.
The new one is held to its length at the endpoint first, so a password too short
to ever be accepted is refused with `422 validation_failed` without spending a
bcrypt run on it, and without the caller having to guess whether the current
password was the problem. On success the new hash is stored
and the user's refresh token is deleted. No new tokens are issued and the body is
empty, which forces the client to log in again to continue.

## Admins

Public signup can only ever produce `user`: `role` is not an accepted field, and
the service passes the role itself. The one admin path is a startup seed:

- If `ADMIN_USERNAME` and `ADMIN_PASSWORD` are both set and no admin exists, one
  is created with a derived `@gateway.local` address, held to the same username and
  password rules a caller gets `422 validation_failed` for.
- If an admin already exists, the seed is a no-op — the environment cannot
  overwrite a password or create a second admin, and a pair that would not pass
  those rules is not an error either, because nothing is going to use it.
- If either variable is missing, the gateway logs a warning and starts anyway.

`role` is constrained by the database to `user` or `admin`, and `status` to
`active` or `suspended`. Nothing in this release can change either: there are no
admin endpoints yet, so suspending an account is a database write. That is
tracked in `docs/fxts_gateway/TODO.md`.

What a role changes is not what its bearer may do. Both roles carry the same four
scopes, and the only difference is attribution: a command published for an admin
carries `source: GATEWAY_ADMIN`, one for a user carries `GATEWAY_USER`, and
`cmd/accountctl` publishes `ACCOUNTCTL`. `fxts_trading` treats that as a record of
who published, granting nothing — it still refuses a `FORCE_CLOSE` from anything
but `RISK_ENGINE`. An unrecognized role publishes nothing at all: `POST /orders`
answers `500 internal_error` rather than putting a source trading would reject onto
a topic after accepting the order.

## Configuration

| Variable               | Required | Default   | Notes                                             |
| ---------------------- | -------- | --------- | ------------------------------------------------- |
| `JWT_KEY`              | yes      | none      | 64 hex chars → 32 bytes; signs access tokens      |
| `JWT_REFRESH_KEY`      | yes      | none      | 64 hex chars → 32 bytes; signs refresh tokens     |
| `DATABASE_URL`         | yes      | none      | Postgres DSN                                      |
| `HOST`                 | no       | `0.0.0.0` | bind address                                      |
| `PORT`                 | no       | `8080`    | bind port                                         |
| `DB_MAX_CONNS`         | no       | `10`      | pool ceiling                                      |
| `TOKEN_SWEEP_INTERVAL` | no       | `5m`      | purge cadence; `0` disables it                    |
| `ADMIN_USERNAME`       | no       | none      | startup seed only                                 |
| `ADMIN_PASSWORD`       | no       | none      | startup seed only                                 |
| `LOG_LEVEL`            | no       | `info`    | `debug`, `info`, `warn`, `error`                  |

`config.Load` reads these plus the trading and platform variables —
`TRADING_DATABASE_URL` (required, the read-only DSN), `TRADING_DB_MAX_CONNS`
(default 5), `MQ_KIND`, `KAFKA_BROKERS`, `PULSAR_URL`, `PULSAR_ADMIN_URL`,
`DEBUG_PORT` (default `8084`), `TOPIC_ORDERS`, `TOPIC_ACCOUNTS`, `TOPIC_TRADES`,
`TOPIC_QUOTES`, `ORDER_RATE_PER_USER_PER_SEC` (default 5), and the stream knobs
`INSTANCE_ID`, `GROUP_TRADES`, `GROUP_QUOTES`,
`WS_MAX_CONNECTIONS`, `WS_TRADES_MAX_PER_USER`, `WS_SEND_QUEUE_MAX`,
`WS_PING_INTERVAL`, `WS_QUOTE_MAX_AGE` and `WS_QUOTE_MAX_SKEW`. `.env.example`
documents each one, `docs/fxts_gateway/DATABASE.md` explains the read pool, and `docs/fxts_gateway/DEPLOY.md`
explains what the broker owes the two consumer groups. `Load` reads the broker block
without requiring it, then both binaries call `config.RequireMQ` before they can
answer anything — a gateway that cannot publish would answer `POST /orders` with
`503` forever, which is worse than not running (`docs/adr/fxts_gateway/0010`). The four topic names
default to the contract's, so a deployment that names nothing publishes and streams
what `fxts_trading` already uses; the gate then asks the broker whether each name this
process touches exists — `TOPIC_ORDERS`, `TOPIC_TRADES` and `TOPIC_QUOTES` for
`cmd/server`, `TOPIC_ACCOUNTS` for `cmd/accountctl` — and a missing one stops the
process at startup, as does naming `MQ_KIND` without the endpoints that kind needs.

The two keys have no fallback on purpose. A default secret committed to a
version control is a secret anyone can read, and anyone who can read the source
could mint an access token. Missing keys, a malformed key, or a database that
cannot be reached stop the process at startup rather than degrading into an
insecure state.

There is no key rotation: tokens are not marked with a `kid`, so a new key
invalidates every issued token, and the old one must stay available until the
15-minute access tokens and 7-day refresh tokens have all aged out.

## Logging

Request logs contain the method, path, status and duration. Neither headers nor
bodies are logged at any level; even malformed or oversized requests remain
subject to the handler's normal body-reading rules.

A published command logs one `info` line with `topic`, `command_id`, `command_type`,
`source`, `user_id` and `account_id`, plus `order_id` for the two order commands.
None of those are secrets and none are credentials, and they are the whole record of
a publish: `command_id` is never stored, so this line is what a maintainer has when an
order never appeared in trading (`docs/adr/fxts_gateway/0003`, `docs/fxts_gateway/TODO.md`).
