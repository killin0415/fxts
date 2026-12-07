# Deploying

How to run `fxts_gateway` against a PostgreSQL server and a message queue you already
operate. `compose.yaml` is a development convenience — this service's Postgres container
and nothing else — and everything in it is replaceable. The gateway's three dependencies
all live outside this service: a database it owns, `fxts_trading`'s database read
through its published views, and the broker `fxts_trading` consumes from. A deployment
that already runs Postgres and Kafka/Redpanda or Pulsar needs no container from either
compose file, and running two brokers is the one thing it must not do: the gateway
publishes to whatever `fxts_trading` consumes from, so a second broker means commands
nobody reads.

What is quoted below was run on 2026-11-25 against the local stack — two PostgreSQL 17
instances on 5432 and 5433, and a single-node Redpanda on 9092 with
`auto_create_topics_enabled=false` and the topics its one-shot created — and the quoted
lines are the ones that came out.

## What the process needs

| | |
|---|---|
| One binary, plus its operator's tool | `go build ./cmd/server` and `go build ./cmd/accountctl`. Both Kafka and Pulsar adapters are compiled in — they come from `fxts_common/broker` — and `MQ_KIND` picks one at startup, so the artifact deployed to either broker is the same artifact. Both binaries read the same environment. |
| A PostgreSQL it can write | `DATABASE_URL`, no default. It applies `internal/repo/schema.sql` on every start and owns three tables: `users`, `refresh_tokens`, `account_bindings`. |
| A PostgreSQL it can read as a role that cannot write | `TRADING_DATABASE_URL`, no default. `fxts_trading`'s database, three `gateway_*` views, one role (`docs/adr/fxts_gateway/0002`). |
| A broker it can produce to and read from | `KAFKA_BROKERS` or `PULSAR_URL` — and, under Pulsar, `PULSAR_ADMIN_URL`, which is what the startup gate and `fxts_gateway_consumer_lag` ask the cluster through (`docs/adr/fxts_gateway/0010`). The two streams consume `fx.trades` and `fx.quotes` under a group named after this instance, and acknowledge what they have fanned out, so there are offsets and a lag of ours (`docs/adr/fxts_gateway/0015`). |
| A clock that agrees with `fxts_trading` | The command envelope is stamped here and judged there; token `exp` and `iat` are judged here. |
| Two ports | `HOST:PORT` (`8080`) for callers, behind nginx; `HOST:DEBUG_PORT` (`8084`) for `/healthz`, `/readyz`, `/metrics` and `/debug/pprof`, which the proxy must not route (`docs/adr/fxts_gateway/0011`). |

With a signing key, either DSN, `MQ_KIND`, or a broker endpoint that kind needs missing,
the process exits at startup rather than guessing. Four starts, four reasons, each exit
1, quoted from 2026-11-28:

```
2026-11-28T03:08:38.697+08:00 ERROR config: JWT_KEY is not set
2026-11-28T03:08:38.880+08:00 ERROR DATABASE_URL is not set
2026-11-28T03:08:39.062+08:00 ERROR config: MQ_KIND must be "kafka" or "pulsar", got "redpanda"
2026-11-28T03:07:47.153+08:00 ERROR config: MQ_KIND is not set (expected "kafka" or "pulsar")
```

That is deliberate. A gateway that starts without a broker answers `GET /orders` correctly
and `POST /orders` with `503` forever, which is worse than a process that is not running, so
both binaries check the broker settings before they can answer anything — including
`cmd/accountctl`, whose whole job is one publish:

```
2026-11-28T03:07:47.535+08:00 ERROR accountctl: config: MQ_KIND is not set (expected "kafka" or "pulsar")
```

The middle of the first block has no `config:` prefix because it comes from the shared
environment reader, which all three services use (`docs/adr/fxts_gateway/0010`); the two signing-key
lines are this service's own check.

Build from a pinned release and record it in your deployment metadata: `go.mod` pins
`github.com/kurotail/fxts/backend/fxts_common` to a tag, and the command envelope is that module's
contract (`docs/fxts_common/MESSAGES.md`). A gateway built against a different tag of it
than the `fxts_trading` it publishes to is a contract question you will answer from log
lines. Build with Go 1.27.3, whose standard library includes `uuid`
(`docs/adr/fxts_common/0001`, toolchain amendment).

## Pointing it at an existing PostgreSQL

### Give it a database or a schema of its own

`schema.sql` is embedded in the binary and applied at every start. Every statement is
`CREATE TABLE IF NOT EXISTS`, so it is additive: it will not reconcile a table that already
exists with a different shape, and it will never drop anything.

Its three names — `users`, `refresh_tokens`, `account_bindings` — are unqualified and
generic, and `users` in particular is what every other application in a shared database
already calls its accounts table. `IF NOT EXISTS` means the DDL finds someone else's
`users` and adds nothing; what makes the mistake visible is the unique index on
`lower(email)`, which PostgreSQL cannot build on a table that has no such column. This is
what a shared database says, from a real run:

```
2026-11-25T17:11:31.762+08:00 ERROR repo: cannot apply schema.sql: ERROR: column "email" does not exist (SQLSTATE 42703)
exit=1
```

So the rule is the one trading's deployment doc states — whatever `search_path` resolves
to must be either empty of those names or already this gateway's — and an SQLSTATE that
names someone else's table is a cheaper way to learn that than a request path that
serves it. Checking first is cheaper still:

```sql
SELECT to_regclass('users'), to_regclass('refresh_tokens'), to_regclass('account_bindings');
```

Run it through the DSN you are about to hand the process, before its first start. Three
`NULL`s is a clean database; three names is a database this gateway already owns, which is
what a restart against an existing deployment looks like:

```
 users | refresh_tokens | account_bindings
(1 row)
```

Anything else is a deployment pointed at the wrong database, and the fix is the DSN, not
the table.

**A dedicated database** — the simplest thing, and the shape `docs/fxts_gateway/DATABASE.md` assumes:

```sql
CREATE ROLE fxts_gateway_app LOGIN PASSWORD '…';
CREATE DATABASE fxts OWNER fxts_gateway_app;
```

`DATABASE_URL=postgres://fxts_gateway_app:…@db-host:5432/fxts?sslmode=require`

A role that owns the database can create tables in `public`, because on PostgreSQL 15+
`public` is owned by `pg_database_owner`. A role that does not own the database gets
`permission denied for schema public` — so for a shared database:

**A dedicated schema** — same service, on a database shared with other applications:

```sql
CREATE ROLE fxts_gateway_app LOGIN PASSWORD '…';

-- In the database the gateway will use, run as that database's owner:
CREATE SCHEMA gateway AUTHORIZATION fxts_gateway_app;
```

`CREATE SCHEMA` needs `CREATE` on the database, so either run it as the database's owner
once, or grant that `CREATE` to whoever deploys. Owning the schema is enough from then on:
it is what lets the app role create and alter its own three tables without `CREATE` on
`public` and without another application being able to alter them.

Put the schema in the DSN, because `schema.sql` does not qualify its own names — the same
`to_regclass` check above then resolves inside that schema:

```
DATABASE_URL=postgres://fxts_gateway_app:…@db-host:5432/fxts?options=-c%20search_path%3Dgateway&sslmode=require
```

URL-encode the space (`%20`) and the `=` (`%3D`), or the parameter arrives split. Note that
this is the *write* pool: the read pool's DSN carries trading's database and whatever
schema trading published its views in, not this one.

**TLS and authentication** are the DSN's business, not the service's: `sslmode`, `scheme`,
`service`, `.pgpass` and the standard `PG*` variables are read by pgx. The server side is
ordinary `pg_hba.conf` — `hostssl … scram-sha-256` is enough.

### Size the pool against the server

`DB_MAX_CONNS` is the ceiling on this service's own pool (default 10) and
`TRADING_DB_MAX_CONNS` on the read-only one (default 5). Both are per instance:

```
Postgres max_connections ≥ instances × (DB_MAX_CONNS + TRADING_DB_MAX_CONNS) + headroom
```

The read pool has a second ceiling the server cannot raise for you — the role's own
connection limit, below.

Nothing here opens a transaction: the DDL is one multi-statement `Exec`, and token rotation
is a single statement (`docs/fxts_gateway/DATABASE.md`, "Queries"). So no session state is held across
statements and the server settings that matter are the cluster-wide ones:

| Setting | What to make sure of |
|---|---|
| `statement_timeout` | Not so low that a purge batch is killed. The largest statement this service writes is a bounded `DELETE` of 1000 rows every `TOKEN_SWEEP_INTERVAL`; a paged `GET /orders` read is the other one. Nothing here sets its own deadline, so the cluster's applies. |
| `idle_in_transaction_session_timeout` | Irrelevant: there is nothing in a transaction to idle in. |
| `max_connections` | Sized as above; `DB_MAX_CONNS` is not a suggestion to the server. |

A login costs a bcrypt comparison at `DefaultCost` — 41 ms on the run quoted below — and
that is CPU, not database time, so a busy login endpoint is not a reason to raise
`DB_MAX_CONNS`.

**A connection pooler in front of Postgres needs one extra setting.** pgx prepares and
caches statements by default, which is per-session state a transaction-mode pooler does not
preserve. Either deploy straight to Postgres, use a pooler in session mode, or turn
prepared statements off in the DSN:

```
DATABASE_URL=postgres://…/fxts?default_query_exec_mode=simple_protocol&sslmode=require
```

That value is read by pgx (`cache_statement`, `cache_describe`, `describe_exec`, `exec`,
`simple_protocol`). Checked on 2026-11-25 with that DSN: the startup reached its broker probe,
which happens after `ApplySchema`, so the multi-statement DDL goes over the simple
protocol — and the read pool needs the same setting if it sits behind the same pooler.

### Grant the read on trading's database

The three views are created by `fxts_trading`'s schema at its startup, so the grant runs
after trading has started at least once against that database:

Run it from the repository root, where that script is
`backend/fxts_trading/scripts/readonly-role.sql`:

```bash
psql 'postgres://<trading-owner>@db-host:5432/fxts_trading' \
  -f backend/fxts_trading/scripts/readonly-role.sql
```

That script is idempotent and creates `fxts_gateway` with `CONNECT`, `USAGE` and `SELECT`
on `gateway_accounts`, `gateway_orders` and `gateway_closes` — no `SELECT` on `accounts`,
`orders` or `closes`, and no write privilege anywhere. That is enough because trading's
views are `WITH (security_invoker = false)`: they run as their owner, so the role needs no
grant on the base tables — which is also why those views expose exactly the columns the
gateway is allowed to see, and nothing else. Replace the script's `replace-me` password
before running it, or afterwards with `ALTER ROLE fxts_gateway WITH LOGIN PASSWORD '…'`;
`TRADING_DATABASE_URL` is what carries the real one.

The grant survives trading's restarts: trading re-applies the views with
`CREATE OR REPLACE VIEW`, and privileges belong to the view rather than to its definition.
Checked on 2026-11-25 by replacing `gateway_accounts` with its own definition and reading
it again as the role — the `SELECT` grant was still there and the count still came back.

In a dedicated-schema deployment, grant it by hand against that schema:

```sql
CREATE ROLE fxts_gateway WITH LOGIN PASSWORD '…' CONNECTION LIMIT 20;
GRANT CONNECT ON DATABASE fxts_trading TO fxts_gateway;
GRANT USAGE ON SCHEMA trading TO fxts_gateway;
GRANT SELECT ON trading.gateway_accounts, trading.gateway_orders,
                trading.gateway_closes TO fxts_gateway;
```

Verify it the way the gateway will see it — as the role, on the views, and then a base
table it must not reach:

```
$ psql 'postgres://fxts_gateway:…@127.0.0.1:5433/fxts_trading' -c 'SELECT count(*) FROM gateway_accounts'
 count
-------
   141

$ psql 'postgres://fxts_gateway:…@127.0.0.1:5433/fxts_trading' -c 'SELECT count(*) FROM orders'
ERROR:  permission denied for table orders
```

The second must fail. If it succeeds, the role has more than the read contract gives it.

```
TRADING_DATABASE_URL=postgres://fxts_gateway:…@db-host:5432/fxts_trading?sslmode=require
TRADING_DB_MAX_CONNS=5
```

**The role's `CONNECTION LIMIT 20` is the ceiling most likely to be hit first**, and it is
a grant, not a pool setting: `TRADING_DB_MAX_CONNS` cannot exceed it. Instances × that pool
ceiling must stay under 20 — four instances at the default 5 is exactly 20, and a fifth
instance is a deployment that fails only under load, because the startup `Ping` needs a
single connection. `503 trading_unavailable` is the only thing a request shows — the
Postgres error behind it is never logged — so `psql` as the role is how you tell this
ceiling apart from a wrong grant, and `docs/fxts_gateway/PRODUCTION.md` says which of the two to take.

```sql
SELECT count(*) FROM pg_stat_activity WHERE usename = 'fxts_gateway';
```

is the headroom check, and `ALTER ROLE fxts_gateway WITH CONNECTION LIMIT …` is the
bigger-grant option.

Two things the deployed process does **not** need:

- No writes anywhere in trading's database, and no `gateway_*` table standing in for a
  view: `repo.RequireViews` accepts `relkind` `v` or `m` only, so a copied table is a
  startup failure rather than a silent drift (`docs/fxts_gateway/DATABASE.md`).
- No `TRADING_DATABASE_URL_ADMIN`. That variable exists for `internal/repo/views_test.go`,
  which needs trading's owner to seed rows it then reads back as `fxts_gateway`. The
  deployed process never reads it, and putting it in a production environment file buys
  nothing while advertising a DSN that could write.

## Pointing it at an existing Kafka or Redpanda

The gateway produces and consumes: order commands and account provisioning go out, and
the two live streams read `fx.trades` and `fx.quotes` back (`docs/adr/fxts_gateway/0007`). Four topics
matter, and all four belong to trading's contract
(`docs/fxts_common/MESSAGES.md`):

| Topic | Variable | Partitions | Who consumes it |
|---|---|---|---|
| `fx.orders` | `TOPIC_ORDERS` | 6 | `fxts_trading`, shared group |
| `fx.accounts` | `TOPIC_ACCOUNTS` | 6 | `fxts_trading`, shared group |
| `fx.trades` | `TOPIC_TRADES` | 6 | this gateway, one group **per instance** (`docs/adr/fxts_gateway/0007`) |
| `fx.quotes` | `TOPIC_QUOTES` | 1 | this gateway and `fxts_trading`, each per instance |

Names are configurable, so an existing cluster can use its own naming; trading must be
configured with the same names, because it consumes the two command topics and its own
`cmd/loadgen` is what produces `fx.quotes` (`docs/fxts_common/MESSAGES.md`).
`cmd/loadgen -quotes-only` is that producer on its own — prices only, no accounts seeded
and no commands published — which is what a stack someone is trading by hand needs rather
than a load run.

**Create the topics yourself, with trading's counts, and turn auto-creation off.** The
Kafka client is built without `kgo.AllowAutoTopicCreation()`, so a missing topic is a
startup error that names it instead of a topic created at the cluster default — which for
a command topic means one partition, silently capping how commands spread:

```bash
rpk cluster config set auto_create_topics_enabled false
rpk topic create fx.orders fx.accounts fx.trades --partitions 6 --replication-factor 3
rpk topic create fx.quotes --partitions 1 --replication-factor 3
```

Verified on 2026-11-28 against a cluster with auto-creation disabled, pointing
`TOPIC_ORDERS` at a name that did not exist:

```
2026-11-28T03:01:59.562+08:00 ERROR kafka: topics do not exist: fx.nope (UNKNOWN_TOPIC_OR_PARTITION) — they are created by a one-shot or an operator before the service starts, and nothing here creates them (docs/adr/fxts_common/0003)
exit=1
```

The gate is one metadata request for every topic this process will touch, so it names what
is missing rather than what was asked for, and it runs before anything publishes or
subscribes. A topic that exists but has no partitions is a failure too, not a publish that
never lands.

**Ask for a replication factor.** `Publish` waits for every replica still in sync to
acknowledge (`ProduceSync`; one policy for all three services, stated in
`backend/fxts_common/README.md` and `docs/adr/fxts_common/0011`), which is what makes a `202`
mean something to the caller — but how many replicas there are to wait for is the factor you
created the topic with, and "an ack" is not "it survived a leader loss". At replication factor
1, losing that leader loses a command a client was told was accepted, and trading's
deduplication can only make a duplicate harmless: it cannot invent a command that never
arrived (`docs/adr/fxts_gateway/0003`). Retention on the command topics has to outlast
trading's consumer lag, since offsets there are committed only after trading's write committed.

**The partition count is part of the partitioner.** The shared Kafka adapter
(`fxts_common/broker/kafka`) hashes the message key — the account id — with FNV-32a and
takes the remainder of the partition count, which is what `fxts_trading`'s consumers rely on
for one account's commands to keep their order; the same function is in the one adapter all
three services use, so a key's partition is the same whichever service produced it. Two
deployment consequences:

- Growing a command topic's partitions re-maps every key, so an account's commands can
  then land on two partitions and one account's order spread moves between workers. Do it
  as a coordinated change with trading, or not at all.
- Do not assume Kafka's default murmur2 partitioner. A third producer using it would
  spread the same keys differently from both of these.

**TLS and credentials are not configured.** The shared adapter sets seed brokers, the
partitioner, a produce timeout and a backoff, and nothing else — no SASL, no `ssl://`, no
token. The transport has to be protected where it runs — a private network, a VPC, or a
TLS-terminating proxy in front of the broker.

**Idempotent writes are on, as they are for the other two services.** franz-go enables them
unless a client opts out, and `fxts_common/broker/kafka` does not, so the broker
deduplicates a retry inside one producer session. Trading's `order_id` primary key is still
what answers `duplicate` rather than double-executing, and it is still what covers the case
idempotence does not: a publish that reached the broker before this process died and is sent
again after, under a new producer id (`docs/adr/fxts_gateway/0003`, `docs/adr/fxts_gateway/0016`). It needs a broker
that supports idempotent producer sessions — Kafka 0.11 or newer, Redpanda among them — and
franz-go falls back to non-idempotent writes when the broker reports it unsupported, so an
old broker behaves as this service used to rather than failing to start.

**A broker that is not reachable stops the process**, with the reason. Verified on
2026-11-29 by pointing `KAFKA_BROKERS` at a port nothing listens on, with both databases
reachable so the gate is the step that fails:

```
2026-11-29T00:21:13.838+08:00 ERROR kafka: broker unreachable at 127.0.0.1:9099: unable to dial: dial tcp 127.0.0.1:9099: connect: connection refused
exit=1
```

A crash loop here is the correct behaviour, and it is the reason an orchestrator should
restart rather than page on a startup failure: the alternative is a service answering `202`
while publishing nothing. During a request, a publish failure answers
`503 order_publish_failed` and nothing is retried or stored: the command exists nowhere
(`docs/adr/fxts_gateway/0003`), and the client has no id to retry it with (`GLOSSARY.md`, "Command id").

## Pointing it at an existing Pulsar

`MQ_KIND=pulsar` needs two URLs: `PULSAR_URL=pulsar://broker:6650` for the traffic and
`PULSAR_ADMIN_URL=http://broker:8080` for the questions (`docs/adr/fxts_gateway/0010`,
`docs/adr/fxts_common/0009`). The admin endpoint is not optional: the Go client has no
`TopicExists`, so asking whether the topics already exist is an admin call, and
`fxts_gateway_consumer_lag` is read the same way. Naming the kind without it is a startup failure
(verified 2026-11-28):

```
2026-11-28T03:02:08.346+08:00 ERROR config: PULSAR_ADMIN_URL is not set — it is what the startup gate and the lag metric ask the broker through
exit=1
```

Topic names go to the client verbatim, so the tenant and namespace are part of what you
configure, and trading has to be configured with the same names:

```
TOPIC_ORDERS=persistent://fx/trading/fx.orders
TOPIC_ACCOUNTS=persistent://fx/trading/fx.accounts
TOPIC_TRADES=persistent://fx/trading/fx.trades
TOPIC_QUOTES=persistent://fx/trading/fx.quotes
```

**Auto-creation must be off, or the deployment can still get a topic of the wrong type.**
The gate asks the admin API for metadata and refuses a name it cannot see
(`fxts_common/broker/pulsar`), which is why nothing here can conjure a topic by asking for it
(`docs/adr/fxts_common/0003`). A namespace with auto-creation enabled is still a hazard:
whatever else creates a topic gets the namespace's default type, which is `non-partitioned`,
and a partitioned topic's count cannot be changed after it exists — so the quiet outcome is a
topic that can never be widened. Per-account ordering does not depend on the partition count
(`Key_Shared` dispatches on the message key at the consumer, as
`docs/fxts_trading/DEPLOY.md` explains), but the spread across brokers does. Create
everything partitioned first, then disable auto-creation:

```bash
pulsar-admin --admin-url http://broker:8080 tenants create fx
pulsar-admin --admin-url http://broker:8080 namespaces create fx/trading
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.orders -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.accounts -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.trades -p 6
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.quotes -p 1
pulsar-admin --admin-url http://broker:8080 namespaces set-auto-topic-creation \
  --disable fx/trading
```

The namespace's other policy is the one this service can be hurt by: a namespace with
`delete_when_no_subscriptions` removes a command topic that `fxts_trading` has not
subscribed to yet — before trading has started, or after it has been stopped for long
enough. That is a startup failure naming the topic rather than an outage, and trading's
`docs/fxts_trading/DEPLOY.md` is where the two policies and their measurements are argued.

**Producers are cached per topic for the life of the process**, built on first use. The
client closes a producer whose topic the broker reports gone, and the gateway drops its
cached handle so the next publish builds a fresh one — so recreating a topic the broker
deleted is enough, without restarting anything.

**A full producer queue fails rather than waiting** (`MaxPendingMessages` 1000, 1 ms and
100-message batching, `DisableBlockIfQueueFull: true` — the settings `fxts_trading`'s
producer uses and the ones this service had, with the blocking reversed because the shared
adapter's other caller is a decision loop that must not stall). A caller therefore gets
`503 order_publish_failed` as soon as the queue is full instead of after a wait
(`docs/adr/fxts_gateway/0016`). `SendTimeout` is still 5 seconds, so a broker that accepts the message but
stops answering shows up as that same `503` after up to five seconds rather than as a hung
request.

The Pulsar client is built with no `Authentication` and no TLS, exactly as trading's is:
same rule as the Kafka section, protect the transport where it runs.

## Consuming the two live streams

`GET /ws/trades` and `GET /ws/quotes` are the first place this service reads from the
broker instead of only writing to it. `cmd/server` starts one consumer per topic, from the
same `MQ_KIND` and the same endpoint as the producer — a deployment cannot publish to
Kafka and consume from Pulsar — and refuses to start if either topic is missing.

**The group names are per instance, and that is the whole fan-out.** `GROUP_TRADES` and
`GROUP_QUOTES` default to `fxts-gateway-<stream>-<INSTANCE_ID>`, with `INSTANCE_ID`
defaulting to the hostname and to `0` when the hostname is not usable. Every instance must
receive every message, because a trade stream is filtered by ownership afterwards: an
instance holding half the topic can only ever stream half of a user's events. Pulsar has no
broadcast subscription, so a distinct subscription name per instance is the mechanism, and
Kafka gets the same shape from a distinct group per instance (`docs/adr/fxts_gateway/0007`).

Two consequences of that naming:

- A group name in trading's namespace is refused at startup — joining `fxts-trading-quotes-…`
  would consume *trading's* messages and stream a partial feed while looking healthy:

  ```
  2026-11-28T03:02:08.528+08:00 ERROR config: GROUP_TRADES must not start with "fxts-trading-": that namespace belongs to fxts_trading's own consumers, and joining it consumes their messages
  ```

- Every retired instance leaves a subscription behind on Pulsar. `pulsar-admin topics
  unsubscribe <subscription> persistent://fx/trading/fx.trades` is an operator's job after
  an instance is gone for good: the alternative is a cursor and a backlog on a topic
  nobody reads, which is how a retention policy looks effective while it is not.

**Both topics start at the topic's end, and everything read is acknowledged.** A gateway
that replayed a topic on every start would flood sockets that have no use for it — a quote
batch from an hour ago is not a price, and an order event from yesterday is already in
`GET /orders` (`docs/adr/fxts_gateway/0008`). "Start at the end" applies to a group or subscription that
has no position: because the hub now acknowledges what it has fanned out
(`docs/adr/fxts_gateway/0015`), an instance that restarts under the same `INSTANCE_ID` resumes where it
stopped and reads what the topic still holds from the gap.

| Driver | Offsets | What the broker sees |
|---|---|---|
| Kafka | committed per job, after the fan-out | a group with a real position, so `rpk group describe` answers a lag and a restart resumes at that offset rather than at the tail |
| Pulsar | acknowledged per message, after the fan-out | a real cursor, whose backlog is worth watching |

That is what makes `fxts_gateway_consumer_lag{topic}` a number on both transports
(`docs/adr/fxts_gateway/0013`), and it means a restart has a consequence worth stating: a caller who
connects a second after one may be handed events published during the gap, bounded by the
topic's retention — the broker's memory, not this process's, and still no endpoint offers
catch-up on request (`docs/adr/fxts_gateway/0008`).

Measured on 2026-11-28 on the local stack, with the gateway stopped for the ~14 seconds
`cmd/loadgen` was publishing:

```
$ rpk group describe fxts-gateway-trades-omarchy
STATE                  Empty
TOTAL-LAG              19005
fx.trades  0          25274           0                 28626           3352
```

Then the same binary and the same `INSTANCE_ID` restarted, and within a few seconds the
broker reported `TOTAL-LAG 0` while the process reported
`fxts_gateway_messages_received_total{topic="fx.trades"} 19005` — exactly the events
published while it was down, read from its own committed position and forwarded to nobody,
since no socket was open.

**Retention still has a floor, and it belongs to trading.** `fx.trades` and `fx.quotes` are
retained for trading's consumers and for whoever is debugging, and the retention window is
now also how long a restart can catch up on. Keep retention past trading's worst lag plus
the window you want to be able to read by hand; a gap longer than the retention is
unrecoverable however the group is named (`docs/adr/fxts_gateway/0008`).

**A consumer that dies does not take the sockets with it.** The process goes back to the
broker with a backoff from 250 ms to 10 s, and each open connection is told, once per
outage:

```
WARN stream: stopped reading, going back to the broker stream=quotes error=… retry_in=250ms
WARN stream: cannot start reading stream=quotes error=…
INFO stream: reading stream=quotes
```

Between the first two lines a caller gets `{"type":"status","reason":"stream_paused"}` and
then `stream_resumed`, with the gap in between unrecoverable. Closing the sockets instead
would make a caller re-authenticate and re-choose its accounts for an outage lasting one
retry (`docs/adr/fxts_gateway/0007`).

Verified on 2026-11-28 against the local stack — PostgreSQL on 5432 and 5433, Redpanda on
9092, `INSTANCE_ID` left unset so the hostname is the instance. These two follow the startup
lines that name this instance's groups, which are in "Verifying a deployment" below:

```
2026-11-28T03:01:06.947+08:00 INFO stream: reading stream=trades
2026-11-28T03:01:06.947+08:00 INFO stream: reading stream=quotes
```

They are the only proof that the streams have a broker at all: an absent one is a startup
failure, and a consumer that stops later is a `WARN` rather than an exit.

A missing stream topic stops the process in the same words as a missing command topic,
because the gate is one pass over every topic this process touches:

```
2026-11-28T03:11:28.722+08:00 ERROR kafka: topics do not exist: fx.nope (UNKNOWN_TOPIC_OR_PARTITION) — they are created by a one-shot or an operator before the service starts, and nothing here creates them (docs/adr/fxts_common/0003)
exit=1
```

Point two of them at names that do not exist and both are named in the one line, so a
deployment with two typos is one restart rather than two (`docs/adr/fxts_gateway/0010`):

```
2026-11-28T03:11:28.961+08:00 ERROR kafka: topics do not exist: fx.also.nope (UNKNOWN_TOPIC_OR_PARTITION), fx.nope (UNKNOWN_TOPIC_OR_PARTITION) — they are created by a one-shot or an operator before the service starts, and nothing here creates them (docs/adr/fxts_common/0003)
exit=1
```

**An idle quote topic is not a broken consumer.** Nothing in `fxts_trading` produces
`fx.quotes` except its `cmd/loadgen`, so on a deployment with no generator a quote stream
opens, answers one snapshot with an empty `quotes` array, and then says nothing forever.
Measured on 2026-11-28 with nothing publishing, against a real logged-in token:

```
upgrade: HTTP/1.1 101 Switching Protocols
frame: {"type":"quote_snapshot","quotes":[]}
```

The same request a few seconds after `cmd/loadgen` was running:

```
upgrade: HTTP/1.1 101 Switching Protocols
frame: {"type":"quote_snapshot","quotes":[{"symbol":"AUDUSD","ask":"1.1897200000","bid":"1.1892500000","timestamp":"2026-11-27T18:59:12.397463114Z"},…]}
frame: {"type":"quote_batch","timestamp":"2026-11-27T18:59:12.597455657Z","quotes":[{"symbol":"EURUSD","ask":"2.5103800000","bid":"2.5093800000"},…]}
```

Prices cross this edge as the ten-digit text trading published them, never as a float
(`docs/adr/fxts_gateway/0012`), and the snapshot is what a caller that connects between two batches is
handed. `fxts_gateway_quote_symbols` and `fxts_gateway_quote_age_seconds` say the same thing
without a socket (`docs/adr/fxts_gateway/0013`): `0` and no age line is an idle topic, a growing age is a
producer that stopped.

**Not everything on `fx.trades` is an order event, and this edge says so rather than
forwarding it.** Trading publishes account events on that topic too, and it answers a command
it judged stale before it read the payload, which is an event that cannot name an account
(`docs/fxts_common/MESSAGES.md`). Each is refused with one `WARN` and counted, so the noise is
bounded by something you can watch rather than by a log level:

```
WARN stream: cannot use a trade message topic=fx.trades error=command type "CREATE_ACCOUNT" is not an order event
WARN stream: cannot use a trade message topic=fx.trades error=trade event names no account
```

On the restart measured in "Verifying a deployment" below, the process resumed from its own
committed position and read 19,005 messages on `fx.trades`, refusing 1,000 of them — all
account events — and `/metrics` reported exactly the log's number:
`fxts_gateway_messages_refused_total{topic="fx.trades"} 1000` against
`fxts_gateway_messages_received_total{topic="fx.trades"} 19005`.

The other refusal came from a clock, on an earlier run of the same stack where `cmd/loadgen`
was publishing behind a trading consumer far enough behind to judge commands stale. Trading
answers a command it judges stale before it parses the payload, and a payload it never read is
an event that cannot name an account (`fxts_trading/internal/exec/engine.go`), so that whole
period arrives here as one refusal class: 29,260 refusals in that run's log, 25,259 of them
`trade event names no account` and 4,001 account events. Trading caught up, and the last 2,000
messages on the topic were all `OK` with an account id — the no-account class stopped on its
own. That is how the two are told apart: `fxts_gateway_messages_refused_total{topic}` rising
with `fxts_trading_rejections_total{code="STALE_COMMAND"}` rising with it is trading's lag or
someone's clock, and a refusal count that only ever names `CREATE_ACCOUNT` is this edge doing
its job on an account topic that shares the name (`docs/adr/fxts_gateway/0012`, `docs/adr/fxts_gateway/0013`).

The consequence belongs to the caller rather than to the log: a command refused here has no
frame, so a `POST /orders` that trading answered with `STALE_COMMAND` leaves that caller
holding an `order_id` that never appears in `GET /orders` either (`docs/adr/fxts_gateway/0003`). It is
another reason a deployment should keep its clocks honest and its broker lag small
("Clocks are part of the deployment" below): staleness is a rejection this service cannot
report.

## How many instances

The process is stateless: no leader election, no coordination, nothing to route, and
nothing in it that a second instance has to know about the first. Two things are per
instance rather than per deployment, and both are worth knowing before scaling:

- **The order limit.** `ORDER_RATE_PER_USER_PER_SEC` is an in-memory token bucket held by
  `internal/handler`, so N instances let one user publish N × the ceiling. `docs/fxts_gateway/TODO.md`
  has the shared-counter option and why it is not built.
- **The refresh-token purge.** Every instance sweeps every `TOKEN_SWEEP_INTERVAL`. One row
  per user makes the duplicate work trivial and the delete is idempotent, but N instances
  means N sweeps a tick; `TOKEN_SWEEP_INTERVAL=0` on all but one is the quiet option, and it
  says so out loud at startup —
  `server: refresh-token sweep disabled, TOKEN_SWEEP_INTERVAL=0` — which is the honest way to
  record that a process does not sweep.

- **The stream ceilings.** `WS_MAX_CONNECTIONS` and `WS_TRADES_MAX_PER_USER` are held in
  this process's memory, so N instances allow N × `WS_TRADES_MAX_PER_USER` trade streams for
  one user. They are memory ceilings, not politeness: every connection is a goroutine pair
  and a queue of up to `WS_SEND_QUEUE_MAX` frames.
- **The consumer group names.** `INSTANCE_ID` has to be unique per process, not per host
  (`docs/adr/fxts_gateway/0007`). Two instances that resolve the same name read as one consumer, and each
  then streams part of the topic while looking healthy. A rolling deploy that overlaps an
  old and a new instance on one host is exactly that situation, so give each process its own
  `INSTANCE_ID` rather than relying on the hostname.

Add the connection ceilings from the Postgres section:
`instances × (DB_MAX_CONNS + TRADING_DB_MAX_CONNS)` against `max_connections`, and
`instances × TRADING_DB_MAX_CONNS` against the read role's 20.

A restart is not an event for the request path — SIGINT and SIGTERM drain in-flight
requests for ten seconds, and the purge finishes the batch already running before the pools
close — but drain does not make a rolling deploy lossless. A request cut off mid-publish may
or may not have reached the broker, and the client has no id with which to ask
(`docs/adr/fxts_gateway/0003`). Roll when order traffic is low rather than claiming the swap is free.

## The whole environment

Everything the process reads. Nothing guessable has a default; everything tunable does.
`.env.example` is the same list with local values in it, plus one variable a deployment
should not have — `TRADING_DATABASE_URL_ADMIN`, under the read grant.

| ---                                 | ---                                 | ---                                                                                                                                                                                                                     |
| ----------------------------------- | ----------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `JWT_KEY`                           | —                                   | Hex, signs access tokens. Fatal if unset, under 64 characters, or not hex — and only the **first 64 characters** are used, so a 96-character secret is not the secret you think you deployed.                           |
| `JWT_REFRESH_KEY`                   | —                                   | Same rule, signs refresh tokens. Keys are per token type so an access token cannot verify as a refresh token — nothing checks that the two differ, so keep them distinct deliberately.                                  |
| `DATABASE_URL`                      | —                                   | libpq-style DSN; TLS, pooler and exec-mode options go here.                                                                                                                                                             |
| `DB_MAX_CONNS`                      | 10                                  | Pool ceiling on this service's own database, per instance.                                                                                                                                                              |
| `HOST` / `PORT`                     | `0.0.0.0` / `8080`                  | Bind address. nginx terminates TLS and proxies to this.                                                                                                                                                                 |
| `DEBUG_PORT`                        | `8084`                              | The operational port: `/healthz`, `/readyz`, `/metrics`, `/debug/pprof`. `0` turns it off, which removes readiness and metrics from the deployment (`docs/adr/fxts_gateway/0011`).                                                     |
| `TOKEN_SWEEP_INTERVAL`              | 5m                                  | How often expired refresh tokens are purged. A Go duration; `0` turns the purge off and logs a warning.                                                                                                                 |
| `ADMIN_USERNAME` / `ADMIN_PASSWORD` | —                                   | Optional seed pair, used only when no admin exists yet. Both must be set; a malformed pair fails the deploy in that case and an existing admin makes the pair a no-op whatever it says (`docs/fxts_gateway/TODO.md`, Configuration). |
| `LOG_LEVEL`                         | `info`                              | `debug`, `info`, `warn`, `error`, anything else being `info`. HTTP request bodies are never logged.                                                                                   |
| `TRADING_DATABASE_URL`              | —                                   | `fxts_trading`'s database, as the read-only role. TLS options here too.                                                                                                                                                 |
| `TRADING_DB_MAX_CONNS`              | 5                                   | Ceiling on that pool, per instance. The role's own limit of 20 bounds it further.                                                                                                                                       |
| `MQ_KIND`                            | —                                    | `kafka` or `pulsar`. Fatal if unset or misspelled, in both binaries: neither kind is a default, and a gateway with no broker would answer `POST /orders` with `503` forever (`docs/adr/fxts_gateway/0010`).           |
| `KAFKA_BROKERS`                      | —                                    | Comma-separated seed brokers, when `MQ_KIND=kafka`. The client refreshes metadata itself, so seeds are only how it finds the cluster. An empty entry — a trailing comma — is refused rather than dropped. |
| `PULSAR_URL`                         | —                                    | Pulsar service URL, when `MQ_KIND=pulsar`.                                                                                                                                                               |
| `PULSAR_ADMIN_URL`                 | —                                    | Pulsar's HTTP admin endpoint, required under `MQ_KIND=pulsar`: it is how the startup gate asks whether the topics exist and how `fxts_gateway_consumer_lag` is read (`docs/adr/fxts_gateway/0010`, `docs/adr/fxts_common/0009`).                                                                |
| `TOPIC_ORDERS`                       | `fx.orders`                          | What `POST /orders` publishes to. The contract's name, so a deployment that says nothing publishes where `fxts_trading` is already listening; an override is a deploy where two services agreed to disagree (`docs/adr/fxts_gateway/0010`). |
| `TOPIC_ACCOUNTS`                     | `fx.accounts`                        | What `cmd/accountctl` publishes to. Same default, and it is the only topic that process asks the broker about.                                                                                           |
| `ORDER_RATE_PER_USER_PER_SEC`       | 5                                   | Per-user ceiling on `POST /orders`, per instance. `0` refuses every order command — a deployment that means to stop them.                                                                                               |
| `TOPIC_TRADES`                       | `fx.trades`                          | What `GET /ws/trades` reads. A socket that answers `101` and then delivers nothing is worse than no socket, so the gate checks it exists.                                                                |
| `TOPIC_QUOTES`                       | `fx.quotes`                          | What `GET /ws/quotes` reads, same rule. Nothing in `fxts_trading` produces it except `cmd/loadgen`, so an idle topic is a normal deployment rather than a broken consumer.                               |
| `INSTANCE_ID`                       | hostname, else `0`                  | Names this instance's consumer groups. Unique per **process**, not per host: two instances that resolve one name split the topic between them (`docs/adr/fxts_gateway/0007`).                                                        |
| `GROUP_TRADES`                      | `fxts-gateway-trades-<INSTANCE_ID>` | Group or subscription for `fx.trades`. Set it only to match a name the broker already has; `fxts-trading-…` is refused at startup.                                                                                      |
| `GROUP_QUOTES`                      | `fxts-gateway-quotes-<INSTANCE_ID>` | Same for `fx.quotes`. A Pulsar subscription left by a retired instance is unsubscribed by hand.                                                                                                                         |
| `WS_MAX_CONNECTIONS`                | 1000                                | Open streams on this instance; above it an upgrade answers `503 stream_limit`. A memory ceiling, since each socket is a goroutine pair and a queue.                                                                     |
| `WS_TRADES_MAX_PER_USER`            | 4                                   | Trade streams one user may hold here; above it, `429 too_many_streams`. Per instance, so N instances allow N times this.                                                                                                |
| `WS_SEND_QUEUE_MAX`                 | 256                                 | Frames that may wait behind one slow socket before the oldest is dropped. The consumer never blocks on a socket.                                                                                                        |
| `WS_PING_INTERVAL`                  | 30s                                 | How often each socket is probed. A peer that never pongs is closed. Must be positive: no value means "never probe".                                                                                                     |
| `WS_QUOTE_MAX_AGE`                  | 1s                                  | How old a price may be and still appear in the snapshot a new quote stream gets. Older symbols are left out, not shown.                                                                                                 |
| `WS_QUOTE_MAX_SKEW`                 | 5s                                  | How far ahead of this process a quote batch may be stamped. Beyond it the batch is neither broadcast nor kept — that is a producer's clock, not a price.                                                                |

Configuration comes from the process environment and nothing else: the binary never opens
`.env`, and `compose.yaml` does not either — that file is a convenience for the shell, and
the documented way to use it is `set -a; . ./.env; set +a` (`fxts_gateway/README.md`, `docs/fxts_gateway/API.md`).
Sourcing it *overwrites* whatever was exported in that shell, so an exported variable only
wins if you do not source the file. Under systemd, use `EnvironmentFile` and keep the two
apart.

## Clocks are part of the deployment

Every command this service publishes carries a nanosecond timestamp from this process's
clock, and `fxts_trading` refuses one older than `CMD_MAX_AGE` (30 s) or stamped more than
`CMD_MAX_SKEW` (5 s) ahead. So NTP or chrony on this host, as on trading's hosts. What a
host that is 30 seconds behind looks like from here: every `POST /orders` answers `202
pending`, the client polls `GET /orders`, and the order never appears — because trading
rejected the command as stale. Nothing here counts those rejections; trading's
`fxts_trading_rejections_total{code="STALE_COMMAND"}` is the only place the failure is visible
(`docs/fxts_trading/DEPLOY.md`). On this side the same period arrives as
`WARN stream: cannot use a trade message error=trade event names no account`, because trading
answers a stale command before it reads the payload and such an event cannot name an account
("Consuming the two live streams" above).

The gateway's own token checks use the same clock: `exp` and `iat` with a one-second
leeway, and the refresh purge compares against the clock that wrote `expires_at` — never
Postgres's. A host ahead of its clients answers `401 token_expired` on tokens it just
issued; a host behind lets a token outlive its `exp` by the difference plus that leeway.

The same clock decides how this service spells a timestamp. A process's zone comes from
`TZ`, or from the host when it is unset, and the two `timestamptz` columns this service
owns — a user's `created_at` and `updated_at`, an account's `created_at` — are rendered in
it: the same account row answered `"2026-11-28T03:38:41.604349+08:00"` from a process that
inherited this host's zone and `"2026-11-27T19:38:41.604349Z"` from one run with `TZ=UTC`.
Neither is wrong, and a caller has to parse rather than assume (`docs/fxts_gateway/API.md`). Set `TZ` in
the environment file anyway, so every instance of one deployment answers the same way and
the log lines that explain a request are stamped in a zone you chose rather than the
machine's. Everything derived from `fxts_trading`'s bigint nanoseconds — order timestamps,
stream frames — ends in `Z` regardless.

## Running it under systemd

```ini
[Unit]
Description=fxts gateway
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=fxts-gateway
EnvironmentFile=/etc/fxts/gateway.env
ExecStart=/usr/local/bin/gateway
Restart=always
RestartSec=2s
TimeoutStopSec=15s
MemoryMax=1G

[Install]
WantedBy=multi-user.target
```

`ExecStart` is the binary from `go build ./cmd/server`, installed under whatever name you
prefer; `MemoryMax` has to cover `WS_MAX_CONNECTIONS` sockets at their send-queue limit,
which is the biggest thing this process holds (`docs/fxts_gateway/PRODUCTION.md`). `TimeoutStopSec` is
above the ten-second drain, so the process is not killed while a request is still answering
or a purge batch is still running. Keep the environment file 0600 and owned by the service
user: it holds both signing keys, and `docs/fxts_gateway/PRODUCTION.md` says what those keys are worth to
anyone who reads them.

Keep `HOST` on an interface only nginx can reach. The gateway never reads `X-Forwarded-*`,
so nothing can spoof its way into a decision here — but that also means nothing here can
tell a real client address, which is why the edge rules in `docs/fxts_gateway/PRODUCTION.md` are nginx's
job.

## Verifying a deployment

Six checks, in this order: the operational port first because it answers without a caller,
then the API path, then the streams, then what only the broker and the database can confirm.
Each covers something the previous one cannot. Everything quoted here is from one run on
2026-11-28 against the local stack — PostgreSQL on 5432 and 5433, Redpanda on 9092, and
`PORT=8085` because 8080 was taken by something else on that machine. `DEBUG_PORT` stayed at
its default 8084.

1. **The operational port answers.** This is what a load balancer and a monitor look at, and
   it needs no token, no database and no broker request (`docs/adr/fxts_gateway/0011`):

   ```
   $ curl -s http://127.0.0.1:8084/healthz ; curl -s http://127.0.0.1:8084/readyz
   ok
   ready
   ```

   `/healthz` says the process is running. `/readyz` says it finished its startup checks — both
   pools pinged, trading's views present, the topics gate passed, the two stream consumers
   started — and answers `not ready` again while a drain is running, which is how a rolling
   deploy stops sending work to a process that is leaving. `/metrics` is the Prometheus text of
   every series in `docs/fxts_gateway/PRODUCTION.md`, and `/debug/pprof/` answers `200` on the same port.

   A freshly started process prints only the gauges. The labelled counters
   (`fxts_gateway_messages_received_total`, `fxts_gateway_consumer_lag`, `fxts_gateway_commands_published_total`,
   `fxts_gateway_frames_dropped_total`, `fxts_gateway_stream_rejections_total`) appear at their first event, because a
   zero series with labels is a claim about a topic this instance has never fetched
   (`docs/adr/fxts_gateway/0013`).

   ```
   $ curl -s http://127.0.0.1:8084/metrics | grep '^fxts_gateway'
   fxts_gateway_consumer_lag{topic="fx.quotes"} 0
   fxts_gateway_consumer_lag{topic="fx.trades"} 0
   fxts_gateway_db_pool_in_use{pool="gateway"} 0
   fxts_gateway_db_pool_in_use{pool="trading"} 0
   fxts_gateway_db_pool_max{pool="gateway"} 10
   fxts_gateway_db_pool_max{pool="trading"} 5
   fxts_gateway_events_duplicated_total 0
   fxts_gateway_messages_received_total{topic="fx.quotes"} 68
   fxts_gateway_messages_received_total{topic="fx.trades"} 19005
   fxts_gateway_messages_refused_total{topic="fx.trades"} 1000
   fxts_gateway_order_rate_rejections_total 0
   fxts_gateway_quote_age_seconds 934.171458096
   fxts_gateway_quote_symbols 8
   fxts_gateway_stream_slots_max 1000
   fxts_gateway_stream_slots_used 0
   fxts_gateway_streams_open{stream="quotes"} 0
   fxts_gateway_streams_open{stream="trades"} 0
   ```

   Read the last three lines of that block as a diagnosis: eight symbols held with an age of
   934 seconds is a quote producer that stopped fifteen minutes ago, and `0` on both stream
   gauges is nobody connected. On Kafka, a topic this instance has never fetched reports no
   `fxts_gateway_consumer_lag` series at all rather than a `0` (`fxts_common/broker/kafka`), so "no series"
   and "zero lag" are different statements and only one of them is reassuring.

2. **The caller port refuses those paths.** They are not on the tree nginx routes, and that is
   the point — a `/metrics` a client can reach is a pprof a client can reach (`docs/adr/fxts_gateway/0011`):

   ```
   $ curl -s http://127.0.0.1:8085/healthz
   {"error":{"code":"route_not_found","message":"no route matches this request"}}
   ```

   `404`, in this service's envelope, on the port a caller uses.

3. **The startup log.** Everything the process refuses to serve without is checked before it
   listens, so these lines are a summary of the checks rather than a description of intent.
   Real output:

   ```
   2026-11-28T03:01:06.932+08:00 INFO config: JWT_KEY loaded
   2026-11-28T03:01:06.932+08:00 INFO config: JWT_REFRESH_KEY loaded
   2026-11-28T03:01:06.946+08:00 WARN service: ADMIN_USERNAME/ADMIN_PASSWORD not set; no admin account seeded
   2026-11-28T03:01:06.946+08:00 INFO server: publishing order commands kind=kafka topic=fx.orders
   2026-11-28T03:01:06.946+08:00 INFO server: streaming trade events kind=kafka topic=fx.trades group=fxts-gateway-trades-omarchy max_connections=1000 trades_per_user=4 send_queue=256 ping=30s
   2026-11-28T03:01:06.946+08:00 INFO server: streaming quote batches kind=kafka topic=fx.quotes group=fxts-gateway-quotes-omarchy quote_max_age=1s quote_max_skew=5s
   2026-11-28T03:01:06.946+08:00 INFO instance identity instance_id=omarchy
   2026-11-28T03:01:06.946+08:00 INFO server: sweeping expired refresh tokens interval=5m0s
   2026-11-28T03:01:06.946+08:00 INFO server: listening addr=0.0.0.0:8085
   2026-11-28T03:01:06.946+08:00 INFO server: serving the operational endpoints addr=0.0.0.0:8084
   2026-11-28T03:01:06.947+08:00 INFO debug server listening addr=[::]:8084
   2026-11-28T03:01:06.947+08:00 INFO stream: reading stream=trades
   2026-11-28T03:01:06.947+08:00 INFO stream: reading stream=quotes
   ```

   The two `streaming` lines name the group this instance reads under, which is the only place
   that answer is written down (`docs/adr/fxts_gateway/0007`), and `instance identity` is the `INSTANCE_ID`
   they were built from. `debug server listening` is the shared module's own line about the
   same port (`fxts_common/debug`). The two `reading` lines come after `listening` because a
   stream is a goroutine rather than a gate, and they are what says the topics have a broker at
   all.

   That `WARN` is the true state of a deployment that set neither admin pair, and it is the one
   startup line not to ignore (`docs/fxts_gateway/TODO.md`, Configuration). Every failure mode is
   exit 1 naming the reason, and they surface in the order the checks run — a config value, this
   service's own database, trading's views, the broker. A database that is not listening, from a
   real run against a port nothing holds:

   ```
   2026-11-29T00:21:51.448+08:00 ERROR repo: cannot reach the database: failed to connect to `user=fxts database=fxts_trading`: 127.0.0.1:5599 (127.0.0.1): dial error: dial tcp 127.0.0.1:5599: connect: connection refused
   exit=1
   ```

   An unset variable (`config: JWT_KEY is not set`, quoted earlier) and a missing topic
   (`kafka: topics do not exist: …`, quoted earlier) bookend that. A view nobody published is
   the step between the two pools:

   ```
   2026-11-29T01:17:01.435+08:00 ERROR repo: fxts_trading's database has no view gateway_accounts, gateway_orders, gateway_closes; start fxts_trading once and run backend/fxts_trading/scripts/readonly-role.sql
   ```

4. **An unauthenticated request answers the envelope**, which proves the HTTP layer and the
   error shape without touching a database:

   ```
   $ curl -i http://127.0.0.1:8085/users/me
   HTTP/1.1 401 Unauthorized
   Content-Type: application/json

   {"error":{"code":"missing_authorization","message":"Authorization: Bearer <token> is required"}}
   ```

   A wrong method on a route that needs no token answers the mux's own answer, `Allow` header
   intact — the check that nginx and this service agree on the routing tree:

   ```
   $ curl -s -i -X PUT http://127.0.0.1:8085/auth/login
   HTTP/1.1 405 Method Not Allowed
   Allow: POST

   {"error":{"code":"method_not_allowed","message":"this path does not accept PUT"}}
   ```

   On an authenticated path the `401` comes first, because auth runs before the method check:
   `DELETE /users/me` answers `401`, not `405`. A check that expected `405` there is testing
   the order of two middlewares, not the routing.

5. **A login with wrong credentials** answers `invalid_credentials` and spends a bcrypt
   comparison, which the access log reports as a duration — repeat it when you suspect the pool
   rather than the password, and watch `fxts_gateway_db_pool_in_use{pool="gateway"}` while you
   do:

   ```
   $ curl -s -X POST http://127.0.0.1:8085/auth/login -H 'Content-Type: application/json' \
       -d '{"username":"smoke1","password":"wrong"}'
   {"error":{"code":"invalid_credentials","message":"username or password is incorrect"}}

   2026-11-28T03:16:15.559+08:00 INFO POST /auth/login status=401 duration=48.689313ms
   ```

   Fifty-ish milliseconds on a wrong password is the cost of the hash, not of the database: the
   same cost for an unknown username is deliberate, so timing does not list accounts
   (`docs/fxts_gateway/AUTH.md`).

6. **A real token, then the paths that reach trading.** Signup answers `201` with the user and
   no tokens, so get the token from `POST /auth/login` (or the seeded admin). `GET /accounts`
   is the one check that crosses into trading's database through the read-only role, and a
   bound account proves the whole chain — the binding here, the view there, the ownership
   filter on top:

   ```
   $ curl -s -H "Authorization: Bearer $TOKEN" http://127.0.0.1:8085/accounts
   {"items":[{"account_id":"01a21e84-6044-704b-9808-72fb4949b1af","alias":"docs3","status":"active","balance":"1000009.8800000000","quota":"1000009.8800000000","open_orders":0,"used_margin":"0.0000000000","provisioned":true,"created_at":"2026-11-28T03:38:41.604349+08:00"}]}
   ```

   Money in that body is fixed-scale text, not a number, because it crossed a view and this
   service does not round it (`docs/fxts_gateway/DATABASE.md`). An account with nothing open reports
   `0` and `"0.0000000000"` rather than an empty string — trading publishes orders, not
   aggregates, so there is no aggregate row for it (`docs/adr/fxts_gateway/0017`), and a check that
   expected `""` was checking the absence of a row rather than the state of the account.
   `GET /orders` is the same shape with a cursor: `{"items":[],"next_cursor":null}` when
   the user has none. A `503 trading_unavailable` is trading's database, not the caller.

7. **Publish through it.** `cmd/accountctl` mints an account id, records the binding, publishes
   `CREATE_ACCOUNT`, and then watches `gateway_accounts` for ten seconds to report whether
   trading applied it — the publish path plus trading's consumer, reported rather than assumed
   (`docs/adr/fxts_gateway/0001`):

   ```
   2026-11-28T02:57:31.936+08:00 INFO service: command published topic=fx.accounts command_id=01a21e5e-b11c-7ceb-b21a-25e7fa0e6632 command_type=CREATE_ACCOUNT source=ACCOUNTCTL user_id=01a21e5e-9ede-7c4e-a19d-5da95c6e3eba account_id=01a21e5e-b11a-779f-8a0f-1bf0152e3bdb
   2026-11-28T02:57:31.936+08:00 INFO accountctl: account bound and published account_id=01a21e5e-b11a-779f-8a0f-1bf0152e3bdb user_id=01a21e5e-9ede-7c4e-a19d-5da95c6e3eba alias=Main account balance=1000000.0000000000 topic=fx.accounts
   2026-11-28T02:57:32.438+08:00 INFO accountctl: fxts_trading has the account account_id=01a21e5e-b11a-779f-8a0f-1bf0152e3bdb
   ```

   Then `POST /orders` answers `202` with the gateway's own order id and `{"status":"pending"}`,
   and `GET /orders` shows the order once trading has consumed the command — `open`, then
   `closed` after a close, with the close block and the balance change trading computed:

   ```
   $ curl -s -X POST http://127.0.0.1:8085/orders -H "Authorization: Bearer $TOKEN" \
       -H 'Content-Type: application/json' \
       -d '{"action":"place","account_id":"01a21e5e-b11a-779f-8a0f-1bf0152e3bdb","symbol":"EURUSD","side":"buy","amount":1000}'
   {"order_id":"01a21e60-c6bb-7863-9f1b-0f4fe35c7e7c","status":"pending"}

   $ curl -s -H "Authorization: Bearer $TOKEN" 'http://127.0.0.1:8085/orders?limit=5' | jq -c '.items[0] | {order_id, symbol, status, amount}'
   {"order_id":"01a21e60-c6bb-7863-9f1b-0f4fe35c7e7c","symbol":"EURUSD","status":"open","amount":1000}
   ```

   There is no `command_id` in that body to retry with (`docs/adr/fxts_gateway/0003`), and `pending` is not
   trading's verdict — it is this service having published. What trading did arrives on
   `GET /ws/trades`, which is the next step; `docs/fxts_gateway/API.md` has the full curl sequence.
   `fxts_gateway_commands_published_total{type,outcome}` counts the publish either way, so a
   publish path that started failing is a rate rather than a log line (`docs/adr/fxts_gateway/0016`).

8. **Open both streams**, because every check above can pass with a broken consumer. The two
   refusals an upgrade can answer are in `docs/fxts_gateway/API.md`; what an accepted one looks like, from a
   raw socket with a real token while `cmd/loadgen` was running and one order was placed and
   closed through the API:

   ```
   upgrade: HTTP/1.1 101 Switching Protocols
   frame: {"type":"trade_event","account_id":"01a21e5e-b11a-779f-8a0f-1bf0152e3bdb","command_type":"place_order","timestamp":"2026-11-27T18:59:48.552190651Z","status":"ok","data":{"order_id":"01a21e60-c6bb-7863-9f1b-0f4fe35c7e7c","symbol":"EURUSD","side":"buy","amount":1000,"order_quote":"2.2524300000","margin":"225.2430000000"}}
   frame: {"type":"trade_event","account_id":"01a21e5e-b11a-779f-8a0f-1bf0152e3bdb","command_type":"close_order","timestamp":"2026-11-27T18:59:52.493863945Z","status":"ok","data":{"close_id":"01a21e60-d28b-76e0-8580-b9726dc0f9f0","order_id":"01a21e60-c6bb-7863-9f1b-0f4fe35c7e7c","symbol":"EURUSD","close_quote":"2.2527300000","balance_change":"0.3000000000","margin_returned":"225.2430000000","balance_after":"1000000.3000000000","quota_after":"999468.5100000000"}}
   ```

   and on the quote stream, within a second of each other:

   ```
   upgrade: HTTP/1.1 101 Switching Protocols
   frame: {"type":"quote_snapshot","quotes":[{"symbol":"AUDUSD","ask":"1.1897200000","bid":"1.1892500000","timestamp":"2026-11-27T18:59:12.397463114Z"},…]}
   frame: {"type":"quote_batch","timestamp":"2026-11-27T18:59:12.597455657Z","quotes":[{"symbol":"EURUSD","ask":"2.5103800000","bid":"2.5093800000"},…]}
   ```

   Four things no request check proves: the token reached the upgrade through whatever is in
   front of the gateway, the consumer is reading the topic the startup line named, the fan-out
   shows this user's events and nobody else's, and `fx.quotes` is being produced by something
   rather than sitting empty. The snapshot frame holds what this process has seen for each
   symbol within `WS_QUOTE_MAX_AGE`, so eight entries mean a producer running and an empty
   array means nobody is publishing (`docs/adr/fxts_gateway/0007`). A deployment where step 7 published an
   order and this step shows nothing has a working HTTP path and a broken consumer, and
   `GET /orders` cannot tell those apart.

9. **Check the broker agrees with the lag metric**, because `fxts_gateway_consumer_lag` is this instance's
   view and `rpk` is the cluster's. With the gateway stopped while `cmd/loadgen` published:

   ```
   $ podman exec fxts-trading-redpanda rpk group describe fxts-gateway-trades-omarchy
   GROUP                  fxts-gateway-trades-omarchy
   STATE                  Empty
   TOTAL-LAG              19005
   fx.trades  0          25274           0                 28626           3352
   ```

   The same binary and `INSTANCE_ID` restarted, and a few seconds later:

   ```
   STATE                  Stable
   TOTAL-LAG              0
   ```

   with the process itself reporting `fxts_gateway_messages_received_total{topic="fx.trades"}
   19005` — the gap read from its own committed position (`docs/adr/fxts_gateway/0015`). Before that commit
   existed, `STATE Empty` with no offsets was all a monitor could see, and there was no lag to
   alarm on. Note that this is per instance: a group named after `INSTANCE_ID` is a position
   this process owns and no other process shares (`docs/adr/fxts_gateway/0007`).

10. **Check the grant and the topics by eye**, since neither is visible from a request: the read
    role must be refused a base table (the pair of `psql` calls above), and
    `rpk topic list` should show `fx.orders`, `fx.accounts` and `fx.trades` at 6 partitions and
    `fx.quotes` at 1. Then check the read role's headroom before load, with the
    `pg_stat_activity` query above: startup needs one connection, load needs
    `TRADING_DB_MAX_CONNS` per instance.

There is no load generator in this service. `fxts_trading`'s `cmd/loadgen` publishes straight to
the topics — which exercises trading and bypasses this service's per-user limit, nginx, and the
publish path entirely, so it is not a way to test `POST /orders`. It is, however, the only thing
that feeds `fx.quotes`, and it is what makes the trade stream answer something other than a
snapshot: without it running, a quote stream opens and says nothing forever (`docs/adr/fxts_gateway/0007`).

## What deployment cannot fix

- **The metrics say what an instance is doing, not what a caller experienced.** `/healthz`,
  `/readyz`, `/metrics` and `/debug/pprof/` exist on `DEBUG_PORT` (`docs/adr/fxts_gateway/0011`), and
  nothing here alarms on them: a deployment that sets no alert on `fxts_gateway_consumer_lag`,
  `fxts_gateway_messages_refused_total` or `fxts_gateway_frames_dropped_total` has numbers nobody reads. There is also
  no per-caller series — no user, account or symbol label, on purpose (`docs/adr/fxts_gateway/0013`) — so
  "this one user keeps being refused" is a log search rather than a query, and a monitor that
  scrapes two instances sees two of every number with no way to add them into a deployment.
- **No TLS or credentials on either broker client** — Kafka or Pulsar, same answer. The
  network is the only thing protecting the topic.
- **No migrations.** `schema.sql` is additive, so a column change is a database recreate,
  not an upgrade (`docs/fxts_gateway/TODO.md`, Migrations). A deployment plan that assumes an in-place
  schema change is a plan that fails on the first one.
- **No key rotation.** Tokens carry no `kid`, so changing `JWT_KEY` invalidates every access
  token issued in the last 15 minutes, and changing `JWT_REFRESH_KEY` logs out every user who
  logged in within the last 7 days. Deploying either key is a user-visible event; plan it as
  one, or build the key set first (`docs/fxts_gateway/TODO.md`, Key rotation).
- **No read or write timeouts.** `http.Server` sets a 10-second `ReadHeaderTimeout`;
  `ReadTimeout` and `WriteTimeout` are unset, so bodies are capped at 1 MiB but connections
  are not (`docs/fxts_gateway/TODO.md`, Request and write timeouts). Until that is fixed, those timeouts
  have to be nginx's — and when they are set here, they must spare `/ws/`: a `WriteTimeout`
  ends a stream mid-broadcast and a `ReadTimeout` ends it between frames.
- **A stream answers "what just happened", not "what happened an hour ago".** `GET /ws/trades`
  now carries trading's rejections, so a rejected order and an unconsumed one are no longer the
  same answer while a caller is watching. They are still the same answer after the socket
  closes: nothing stores the outcome, so an order from an hour ago is only what `GET /orders`
  says (`docs/fxts_gateway/TODO.md`, "What happened to an order", `docs/adr/fxts_gateway/0008`). No deployment step can
  tell you which one a client is complaining about once its stream has gone.

For how the process behaves once it is serving real traffic — the edge, what is limited and
where, shutdown, the read pool's ceiling, secrets — see `docs/fxts_gateway/PRODUCTION.md`.
