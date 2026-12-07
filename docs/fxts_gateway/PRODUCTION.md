# Production notes

How this process behaves once it is serving real traffic, and what that means for the thing
in front of it. `docs/fxts_gateway/DEPLOY.md` is how to point it at a PostgreSQL and a message queue you
already run; this file is about behaviour, not setup.

## The edge

Nginx terminates TLS and forwards plain HTTP. The gateway binds `0.0.0.0:8080` by default,
so the port is only as private as the interface it is bound to — keep it reachable from
nothing but the proxy.

The gateway never reads `X-Forwarded-*`. That is a decision rather than an omission: a
header a client can set cannot be the input to a decision, and nothing here makes a
decision from a client address. Two consequences:

- **Rate limiting for login and signup belongs in nginx**, because it is the only thing that
  can see a client address. Until it is there, `POST /auth/login` and `POST /users` are a
  cheap CPU-amplification target: each costs a bcrypt comparison at `DefaultCost` — 41 ms on
  a local run — and an unauthenticated caller can ask for as many as nginx lets through.
  `DB_MAX_CONNS` bounds database pressure, not CPU (`docs/fxts_gateway/TODO.md`, Rate limiting).
- **No log line or row carries a client address.** "Who changed this alias, from where?" has
  no answer today (`docs/fxts_gateway/TODO.md`, Audit trail).

Two more things the proxy has to do on this service's behalf, because the process does not:

- **Request and write timeouts.** `http.Server` sets a 10-second `ReadHeaderTimeout`, which
  closes a connection that sends its headers slowly. `ReadTimeout` and `WriteTimeout` remain
  unset (`docs/fxts_gateway/TODO.md`, HTTP surface), so a body may arrive at any speed and a response may
  take as long as Postgres or the broker takes. `client_body_timeout` and
  `proxy_read_timeout` are the only bounds on the rest.
- **Nothing else about size.** Bodies are capped at 1 MiB by `http.MaxBytesReader`, which
  answers `400 malformed_json` in the usual envelope. Set nginx's `client_max_body_size` at
  that same value rather than lower: a lower one answers nginx's own `413` HTML page before
  the request arrives, and a client that switches on `error.code` sees neither. In the other
  direction, a socket's inbound frames are capped at 4 KiB here and anything larger closes
  the connection — nginx needs no matching limit, since a frame is not a request body.

The operational endpoints are deliberately not in the tree this proxy forwards. `/healthz`,
`/readyz`, `/metrics` and `/debug/pprof/` answer on `DEBUG_PORT`, 8084, which is a port for a
monitor rather than for the proxy (`docs/adr/fxts_gateway/0011`): a caller asking the public host for
`/metrics` gets this service's own `404 route_not_found`, which is the answer you want.
Scrape 8084 directly, or behind a location only the monitor can reach — pprof on an interface
clients can touch is an endpoint that lets anyone spend this process's CPU.

The two streams additionally need their own `location`, because a plain `proxy_pass` forwards
an upgrade as an ordinary request and answers `200` with a body where `101` is owed:

- `proxy_http_version 1.1` with `Upgrade` and `Connection: $http_connection`, which is what
  makes the handshake reach the gateway.
- `proxy_read_timeout` longer than `WS_PING_INTERVAL`, or the proxy closes an idle stream
  every 60 seconds while the socket behind it stays open.
- No buffering to worry about, and no `client_max_body_size` problem: the response is a
  stream of frames, and nginx streams them as they arrive.

A gateway that is behind a proxy has one more consequence worth naming: `WS_MAX_CONNECTIONS`
and `WS_TRADES_MAX_PER_USER` are per instance, so a proxy that spreads sockets across N
instances allows N times each (`docs/fxts_gateway/DEPLOY.md`, "How many instances").

A sketch of what the proxy owes this service:

```nginx
# in the http block, with a zone sized for the traffic you expect:
limit_req_zone $binary_remote_addr zone=logins:10m rate=5r/m;

location / {
    proxy_pass http://127.0.0.1:8080;
    proxy_http_version 1.1;
    client_max_body_size 1m;
    client_body_timeout 10s;
    proxy_read_timeout 15s;                        # above the 5s Pulsar send timeout
    limit_req zone=logins burst=5 nodelay;         # POST /auth/login, POST /users
}

# The streams are a different kind of request: an upgrade that stays open for minutes.
location /ws/ {
    proxy_pass http://127.0.0.1:8080;              # the URI is forwarded unchanged
    proxy_http_version 1.1;
    proxy_set_header Upgrade $http_upgrade;
    proxy_set_header Connection $http_connection;
    proxy_read_timeout 90s;                        # above WS_PING_INTERVAL, which is 30s
    # No limit_req here: one socket is one request however long it lives, and the
    # ceilings that fit it are the gateway's own (WS_MAX_CONNECTIONS).
}
```

Without that block the upgrade is forwarded as a plain GET and the gateway answers
`websocket_upgrade_required` — a correct refusal about a request that never arrived as an
upgrade, which is how a misconfigured proxy looks like a broken stream endpoint. Once the
handshake succeeds nginx tunnels bytes both ways and buffers nothing, so there is no
`proxy_buffering` to set.

`GET /quotes` needs no block of its own: it is an ordinary GET that answers a JSON body,
so the `location /` above forwards it, and nginx caches nothing by default — which matters
here more than anywhere else, because the endpoint answers `Cache-Control: no-store` to
say that a held snapshot is a market that has moved (`docs/adr/fxts_gateway/0018`). A page
polls it about once a second, so this becomes the busiest route the caller's port answers
and the cheapest one it answers: no database, no publish, one mutex and a slice copy.

`proxy_read_timeout` has to outlast the slowest legitimate request: a login costs a bcrypt
comparison, and a Pulsar publish can wait up to its 5-second `SendTimeout` when the broker
accepts the message and stops answering — a producer queue that is full fails at once rather
than waiting, and answers `503` (`docs/adr/fxts_gateway/0016`). The ten-second drain is a shutdown fact,
not a request budget, but keeping the two near each other keeps a stopped instance from
leaving proxies hanging.

## What is limited, and where

| Endpoint | Limited by | Ceiling | What a refusal guarantees |
|---|---|---|---|
| `POST /auth/login`, `POST /users` | nginx | whatever nginx is configured with | Nothing yet — this is the gap `docs/fxts_gateway/TODO.md`, Rate limiting, describes. And the answer is nginx's own `429` HTML page, not the gateway's envelope, so a client switching on `error.code` sees a different shape from that one limit than from every other. |
| `POST /orders` | `internal/handler`, in memory | `ORDER_RATE_PER_USER_PER_SEC` (default 5), burst of the same size, **per instance** | Nothing was published: the bucket is spent as soon as the token verifies, so an over-limit request is refused before its body is decoded and before trading's database is read. |
| `GET /ws/trades`, `GET /ws/quotes` | `internal/stream`, in memory | `WS_MAX_CONNECTIONS` (1000) across both streams, and `WS_TRADES_MAX_PER_USER` (4) for the trade one, **per instance** | Nothing was opened, and nothing was read from the broker for this caller. `stream_limit` answers `503` and `too_many_streams` answers `429`, and both carry `Retry-After: 1`, which the order limit does not: these two say this process is full, and a client has no other way to know when a slot frees. The third refusal on these endpoints, `gateway_shutting_down`, deliberately has no `Retry-After` — the answer to it is a different instance, not a later attempt at this one. |
| `GET /quotes` | nginx | whatever nginx is configured with | Nothing was published and no database was read: the answer is one mutex and a slice copy from the buffer the quote stream already fans out, which is why there is no gateway-side limiter on it — a guard here would be guarding a read of a map while a page spends its token's fifteen minutes polling once a second (`docs/adr/fxts_gateway/0018`). |

The two stream ceilings are memory ceilings. A socket is a goroutine pair and a queue of
up to `WS_SEND_QUEUE_MAX` frames (256 by default), so `WS_MAX_CONNECTIONS` is really a bound
on how much frame backlog this process may hold — 1000 sockets at their queue limit is a
lot of frames, and the queue is what keeps a slow client from stalling the consumer instead
of being a quota to fill. `fxts_gateway_stream_rejections_total{reason}` counts each refusal
by the answer it gave — `slots_full`, `trades_per_user` or `shutting_down` — and
`fxts_gateway_stream_slots_used` against `fxts_gateway_stream_slots_max` says how close that ceiling is
before anyone has to complain about it (`docs/adr/fxts_gateway/0013`).

The order limit lives here rather than in nginx because a runaway client on that endpoint is
not costing this service CPU — it is publishing commands another service executes with money
behind them — and nginx cannot tell which user a token belongs to. The bucket is in-process
on purpose: the alternative is a database write per request, which turns a rate limiter into
the thing that limits throughput. The honest consequence is that N instances multiply one
user's ceiling by N (`docs/fxts_gateway/DEPLOY.md`, "How many instances").

A refusal answers `429 too_many_requests` in the usual envelope, and the limiter itself logs
nothing: a runaway client is exactly the moment this endpoint gets many requests a second, and
a dedicated line per refusal would make the guard the thing that costs the CPU. What remains
is the ordinary request line, so a rate-limited client shows up as a burst of them:

```
2026-11-25T17:04:40.730+08:00 INFO POST /orders status=429 duration=143.19µs
```

No user id, and no line saying a bucket was the reason. `fxts_gateway_order_rate_rejections_total`
now counts those refusals (`docs/adr/fxts_gateway/0013`), which makes "is anyone hitting the ceiling?" a
query — but there is no user label on purpose, so "which user?" is still a log question, and
the count is per instance: N instances each have their own bucket to spend.

## The two streams, once they are open

A socket that has been upgraded is not a request any more, and most of what this process
does about it is bounded by a number rather than by a decision:

- **It ends when the token does.** The `exp` is read once, at the upgrade, and a timer closes
  the socket at that instant with a `{"type":"status","reason":"token_expired"}` frame
  followed by `1000 normal closure` — the same end a caller would reach by refreshing.
  A refresh token cannot extend a socket that is already open (`docs/fxts_gateway/AUTH.md`).
- **It is probed.** A ping goes out every `WS_PING_INTERVAL` and waits one interval for the
  pong, so a peer that has vanished is noticed within two intervals — 60 seconds at the
  default. That is how a client that is gone is noticed at all: a TCP socket with no traffic
  on it looks identical to one whose peer disappeared.
- **A slow client loses frames, not the stream.** Each connection has a queue of
  `WS_SEND_QUEUE_MAX` frames; when it is full the oldest frame goes and the drop count is
  carried to the connection's closing log line. The consumer never blocks on a socket, so one
  phone on a train cannot slow everybody else's stream. One frame write gets 5 seconds — a
  constant, not a knob — and a write that exceeds it ends the connection: the queue is what
  absorbs a slow reader, so a five-second write means nobody is reading at the other end.
- **Its inbound frames are ignored, with one limit.** A caller may send a frame and nothing
  will read it; one larger than 4 KiB closes the connection with `1009 message too big`.
  There is no client-to-server channel to design, so there is none to accept.
- **Its bindings are chosen once.** The accounts a trade stream may show are read at the
  upgrade and never re-read. Nothing can unbind an account today (`DELETE /users/me` answers
  `409 accounts_exist`), so that snapshot cannot go stale in a way this process would not
  notice; a suspension that happens later is not noticed either (`docs/fxts_gateway/AUTH.md`).
- **A reconnect gets a snapshot only for quotes.** Quote streams are a live view, so a new one
  begins with the newest price per symbol, younger than `WS_QUOTE_MAX_AGE`, and then the
  batches. A trade stream begins empty and shows what happens from then on: there is nothing
  stored to resume from (`docs/adr/fxts_gateway/0008`), and what a socket missed while it was down is
  `GET /orders`.

The fan-out is O(open connections) per message, in this process, on the consumer's goroutine.
A quote batch at ten a second across a thousand sockets is ten thousand queue pushes a second,
which is why the queue is bounded and the consumer is not allowed to wait. The ceilings in the
table above are what keeps that multiplication finite.

## Shutdown

SIGINT and SIGTERM drain in-flight requests for up to ten seconds, which is how podman and
systemd stop a container or a unit; `TimeoutStopSec` has to be above it
(`docs/fxts_gateway/DEPLOY.md`). The refresh-token purge finishes the batch already running — one batch,
with the same ten-second budget as an in-flight request — starts no new one, and the process
joins the worker before closing either pool, so no statement ever reaches a closed pool.

The streams are the part of the drain that outlasts everything else, because they were never
"in flight" in the sense the ten-second budget was written for:

```
2026-11-27T13:03:45.504+08:00 INFO server: shutting down
2026-11-27T13:03:45.504+08:00 INFO stream: ending open streams trades=1 quotes=0
2026-11-27T13:03:45.505+08:00 INFO stream: connection closed stream=trades user_id=01a21b5e-12e4-793e-9ab6-260a35cd3ccb reason=gateway_shutdown dropped=0
2026-11-27T13:03:45.506+08:00 INFO GET /ws/trades status=101 duration=2.004537209s
2026-11-27T13:03:45.506+08:00 INFO stream: stopped reading stream=trades
2026-11-27T13:03:45.506+08:00 INFO stream: stopped reading stream=quotes
```

Each open socket is sent a close frame with status `1001 going away` and the reason
`the gateway is shutting down`, then the consumers stop. The order is deliberate: the sockets
are ended before the consumers, so a frame can never be queued to a connection that has
already been closed.

- A client sees a real close frame rather than a TCP reset, so it can tell "this gateway
  stopped" from "the network broke" and reconnect to another instance.
- An upgrade that arrives during the drain is refused with `503 gateway_shutting_down`, and
  that refusal reaches a real socket only if it lands in the moment before the listener
  closes — a probe during a quiet drain mostly sees `connection refused` instead. Both are
  honest; neither is a `101` that goes silent.
- `WARN stream: drain window closed with streams still open` means a socket was still
  connected when the ten seconds ran out — the process exits anyway. A client that keeps
  reading from a half-closed socket is the only way that looks like a bug.

Drain protects the request path, not the publish. A request cut off mid-publish may or may
not have reached the broker: publishing is at most once, with no retry and no outbox
(`docs/adr/fxts_gateway/0003`), and the client has no command id to ask with (`GLOSSARY.md`,
"Command id"). The streams have the same property in the other direction: a message the
consumer had read but not yet queued is gone, and nothing records what a socket missed while
it was being closed (`docs/adr/fxts_gateway/0008`). Roll instances when order traffic is low, and expect
a caller's stream to break across the roll — reconnecting is the client's job.

## Two clocks

`fxts_trading` rejects a command older than 30 seconds or stamped more than 5 seconds ahead,
so the host publishing them needs NTP: a gateway host 30 seconds behind answers `202 pending`
for every order and the order never appears in `GET /orders`, because trading rejected it as
stale. Its `fxts_trading_rejections_total{code="STALE_COMMAND"}` is where that is counted, and
here it arrives as `WARN stream: cannot use a trade message error=trade event names no
account` — trading answers a stale command before it reads the payload, so the event names no
account and this edge has nothing to send to anyone (`docs/fxts_gateway/DEPLOY.md`).

The gateway's own token checks use its clock for `exp` and `iat`, with a one-second leeway,
and the refresh purge compares against the same clock that wrote `expires_at` — never
Postgres's. A host ahead of its clients refuses tokens it just issued; a host behind honours
them past their expiry.

The quote stream has its own clock rule, and failing it looks like a market that stopped:
a batch stamped more than `WS_QUOTE_MAX_SKEW` (5s) ahead of this process is neither broadcast
nor kept. A gateway host more than five seconds behind the producer that publishes
`fx.quotes` therefore drops every batch it reads — sockets stay open, the snapshot is empty,
and the signs are `WARN stream: quote batch is stamped in the future` repeating at the
produce rate and `fxts_gateway_messages_refused_total{topic="fx.quotes"}` climbing beside
`fxts_gateway_quote_symbols` staying at `0`. NTP matters on this side too, and for a reason the request
path has no: a request path that is behind still serves its own tokens correctly.

## The read pool's ceiling

The read pool's real ceiling is the `fxts_gateway` role's own connection limit (20) rather
than `TRADING_DB_MAX_CONNS`, which defaults to 5. So `instances × TRADING_DB_MAX_CONNS` has
to stay under 20, and the startup `Ping` needs only one connection — which is why an
over-scaled deployment starts fine and fails later:

- `GET /accounts` and `GET /orders` answer `503 trading_unavailable`, and that is all a
  request reveals: the Postgres error behind it is wrapped with its reason by
  `internal/repo` and never logged, so check the role with `psql` rather than the log.
- That role's limit is the first thing to check, and the fix is above the pool rather than
  inside it: `ALTER ROLE … CONNECTION LIMIT`, or a pooler in front of Postgres. Raising
  `TRADING_DB_MAX_CONNS` past the grant buys nothing — the server refuses the connection
  either way.

There is no cache (`GLOSSARY.md`, "Cache"), so every one of those reads reaches trading, and
trading's database being slow or down is visible here as a `503` immediately rather than
answered from stale data. That is the intended shape: an outage must not look like "you have
nothing".

## Secrets

`JWT_KEY` and `JWT_REFRESH_KEY` are hex, at least 64 characters, and have no default — the
server refuses to start without them, because a committed secret would let anyone mint an
access token. Only the first 64 characters are used, so an over-long secret is not the one
in the tokens (`docs/fxts_gateway/DEPLOY.md`, "The whole environment"). They travel only in the process
environment: the binary never opens `.env`, so under systemd the file is an
`EnvironmentFile`, 0600, owned by the service user.

Two properties worth stating for anyone handling an incident:

- **Nothing stores a refresh token**, only its `jti`. A database dump therefore contains
  nothing an attacker can present — but it does contain every bcrypt hash and the whole
  `account_bindings` table, so it is still secret material.
- **Rotating either key is a mass logout.** Tokens carry no `kid`, so `JWT_KEY` invalidates
  access tokens for up to 15 minutes and `JWT_REFRESH_KEY` invalidates every session started
  in the last 7 days (`docs/fxts_gateway/TODO.md`, Key rotation). Treat the rotation as an outage window,
  not a config change.

HTTP logs contain method, path, status and duration at `info`. No log level
captures request bodies or authorization headers. No request id reaches the log
(`docs/fxts_gateway/TODO.md`, HTTP surface).

## What you can see

Two surfaces, answering different questions. `/metrics` on `DEBUG_PORT` answers "is this
instance healthy" and needs no log level; the access log answers "what did this request or
socket do". Neither answers "what did this caller experience" — there is no user, account or
symbol label on any series, on purpose, and no request id reaches a log line. Every series is
`fxts_gateway_`-prefixed and declared in `internal/metrics` (`docs/adr/fxts_gateway/0013`,
`docs/adr/fxts_common/0007`); `/healthz` is liveness and `/readyz` readiness
(`docs/adr/fxts_gateway/0011`, `docs/adr/fxts_common/0006`). A labelled series appears at its first event,
so a missing line means "no events of that kind", not "zero of them" — and on Kafka a topic
this instance never fetched reports no `fxts_gateway_consumer_lag` line at all (`docs/fxts_gateway/DEPLOY.md`).

The log is one line per record, `<ts> <LEVEL> <message> key=value`, from the shared logger with
request metadata from `internal/httplog`:

```
2026-11-28T03:01:06.946+08:00 INFO server: publishing order commands kind=kafka topic=fx.orders
2026-11-28T03:01:06.947+08:00 INFO stream: reading stream=trades
2026-11-28T03:16:15.559+08:00 INFO POST /auth/login status=401 duration=48.689313ms
2026-11-28T02:59:19.812+08:00 INFO stream: trade connection opened user_id=01a21e5e-9ede-7c4e-a19d-5da95c6e3eba accounts=1 expires=2026-11-27T19:12:27Z
```

| Series | What moving means |
|---|---|
| `fxts_gateway_commands_published_total{type,outcome}` | `outcome="error"` is a command that exists nowhere and a caller told `503 order_publish_failed` (`docs/adr/fxts_gateway/0003`). The only record a publish leaves, as a number. |
| `fxts_gateway_order_rate_rejections_total` | Someone over their per-second budget on this instance. No user label, so who is still a log question. |
| `fxts_gateway_stream_rejections_total{reason}` | `slots_full` is `WS_MAX_CONNECTIONS`, `trades_per_user` is `WS_TRADES_MAX_PER_USER`, `shutting_down` is a drain in progress. |
| `fxts_gateway_streams_open{stream}`, `fxts_gateway_stream_slots_used`, `fxts_gateway_stream_slots_max` | How close the socket ceiling is. `0` on both streams beside a `fxts_gateway_messages_received_total` that is moving is nobody connected, not a broken consumer. |
| `fxts_gateway_frames_dropped_total{stream}` | A client reading slower than its topic produces: frames gone for that caller, stream fine. |
| `fxts_gateway_messages_received_total{topic}` | Frozen on one topic while the cluster says this instance's group has lag is this consumer, not the broker. |
| `fxts_gateway_messages_refused_total{topic}` | Messages this edge would not forward — account events on `fx.trades`, a batch stamped beyond `WS_QUOTE_MAX_SKEW`, a producer that changed its wire format. A refusal is not a broken stream (`docs/adr/fxts_gateway/0012`). |
| `fxts_gateway_events_duplicated_total` | The broker handed the same message twice and the ring quieted it (`docs/adr/fxts_gateway/0008`). Climbing says redelivery, not a bug here. |
| `fxts_gateway_quote_symbols`, `fxts_gateway_quote_age_seconds` | `0` symbols is nobody publishing `fx.quotes`; a growing age is a producer that stopped. Both mean a snapshot frame that answers `{"quotes":[]}`. |
| `fxts_gateway_consumer_lag{topic}` | How far behind this instance is, read from its own committed position (`docs/adr/fxts_gateway/0015`). Compare with `rpk group describe` — the metric is one instance's view, the cluster's is the other. |
| `fxts_gateway_db_pool_in_use{pool}`, `fxts_gateway_db_pool_max{pool}` | `trading` pinned at its max is pool exhaustion. `503 trading_unavailable` with `in_use` below `fxts_gateway_db_pool_max` points above the pool — the read role's own connection limit, or the server — which is why that failure is a `psql` question (`docs/fxts_gateway/DEPLOY.md`). |

The lines worth alerting on, in the order they matter:

| Signal | What it means |
|---|---|
| `ERROR` at startup, then exit 1 | A dependency it refuses to serve without: a missing variable, an unreachable database, missing `gateway_*` views, a missing topic. Restart rather than page — the alternative is a service that answers `202` and publishes nothing. `/readyz` answering connection-refused is the same fact from outside (`docs/adr/fxts_gateway/0011`). |
| `503 trading_unavailable` in the request log | The read pool could not answer, and the request line is all you get. The Postgres error behind it — a connection refusal, the role's connection limit, a `42501` from a grant that is wrong — is wrapped by `internal/repo` with its reason, but `ErrTradingDown` is answered from the mapping table and never logged, so tell them apart with `psql` as `fxts_gateway`, and with `fxts_gateway_db_pool_in_use{pool="trading"}` against its max for the one case that is this process's own pool. |
| `ERROR service: publish failed` plus `503 order_publish_failed` | The command did not reach the broker and exists nowhere. The client must not assume it was accepted, and cannot retry it with an id. `fxts_gateway_commands_published_total{outcome="error"}` is the same fact as a rate, which is how a publish path that started failing is noticed before a caller complains (`docs/adr/fxts_gateway/0016`). |
| `WARN sweep: cannot purge expired refresh tokens` | A purge tick failed; the next tick tries again. A database that is down is already visible in the request logs, so this line matters when the request logs are fine. |
| `WARN sweep: batch cap reached, more may remain until the next tick` | The tick purged its cap — 1 000 rows per batch × 50 batches, 50 000 rows — and the rest wait for the next tick. The number says `TOKEN_SWEEP_INTERVAL` is too long, not that anything is broken. |
| `WARN service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded` | No admin exists. Intentional or forgotten, and nothing else distinguishes them (`docs/fxts_gateway/TODO.md`, Configuration). |
| `WARN accountctl: not provisioned yet; the command is published and the account is bound` | Trading's consumer had not reached the command inside `provisionWait` (10 s). Nothing is lost: the binding exists, so the account appears in `GET /accounts` once the consumer catches up. Lag is over there, not in this process. |
| `WARN auth: stale refresh token presented` | Someone presented a refresh token that is not the current one — a client that was logged out, or a second holder of the same token. This is the only line that says anything about a replay (`docs/fxts_gateway/TODO.md`, "Refresh-token replay detection"). |
| `429` on `POST /orders` | One user over their per-second budget on this instance: a burst of request lines and nothing naming the user or the bucket. `fxts_gateway_order_rate_rejections_total` is the count, and `fxts_gateway_stream_rejections_total{reason}` is the same idea for the two stream ceilings. |
| `WARN stream: a connection is too slow, dropping its oldest frames` | A peer that reads slower than its topic produces. Warned once per connection, with `queue_max`; the total is on the closing line as `dropped=` and per stream in `fxts_gateway_frames_dropped_total{stream}`. Frames are gone for that caller, and the stream itself is fine. |
| `WARN stream: stopped reading, going back to the broker`, then `WARN stream: cannot start reading` | The consumer died and the process is retrying with a backoff. The sockets stay open and their callers get `stream_paused`; the pair of lines is what tells a broker outage apart from a gateway that has stopped working. Without a log level, `fxts_gateway_messages_received_total{topic}` frozen while the cluster reports lag for this instance's group says the same thing. |
| `WARN stream: cannot use a trade message` / `cannot use a quote message` | Trading's wire format changed, or something is publishing to the wrong topic. Frames of that kind reach nobody, and the message is skipped rather than stopping the stream — trading's dead-letter topic is where the payload is (`docs/fxts_common/MESSAGES.md`). `fxts_gateway_messages_refused_total{topic}` is what bounds the noise (`docs/adr/fxts_gateway/0012`). |
| `WARN stream: trade event failed` | An order trading could not process. This line is the only place its text appears: the frame the caller gets carries `error_code` and a fixed sentence, not the infrastructure error behind it. |
| `WARN stream: quote batch is stamped in the future` | A producer's clock ahead of this process by more than `WS_QUOTE_MAX_SKEW`: the batch is neither kept nor broadcast, so every socket keeps looking like a market that stopped (`docs/adr/fxts_gateway/0012`). A batch with no decodable price is refused by the contract instead, as `WARN stream: cannot use a quote message`, and both are counted in `fxts_gateway_messages_refused_total{topic="fx.quotes"}`. |
| `WARN stream: drain window closed with streams still open` | Sockets still connected when the shutdown budget ran out. The process exits anyway; the client's reconnect is what makes this whole again. |
| `stream: connection closed … reason=… dropped=N` | Why a socket ended: `token_expired`, `gateway_shutdown`, `write_failed`, `pong_not_received`, `inbound_frame_too_large`, or `client_closed`. The reason is the difference between a client that refreshed too slowly and a gateway that stopped. |

The one line worth having rather than alerting on is the publish itself — topic, command id,
type, source, user and account:

```
INFO service: command published topic=… command_id=… command_type=… source=… user_id=… account_id=…
```

That is the only record a publish leaves. `command_id` is written here and nowhere else, so
"what did this user publish at 14:03?" is a log search and not a query
(`docs/fxts_gateway/TODO.md`, "Correlating a published command").

What the streams do is no longer a log question: `fxts_gateway_streams_open{stream}`, `fxts_gateway_stream_slots_used`
and `fxts_gateway_stream_slots_max`, `fxts_gateway_frames_dropped_total{stream}` and `fxts_gateway_consumer_lag{topic}` are all on
`/metrics` (`docs/adr/fxts_gateway/0013`). What has no number is the per-caller view — which socket, which
account, which frame — and the two `stream: reading` lines at startup remain the only place
that writes down which group this instance reads under (`docs/adr/fxts_gateway/0007`).

Everything deliberately absent is in `docs/fxts_gateway/TODO.md`, and the vocabulary for what is present is
`GLOSSARY.md`.
