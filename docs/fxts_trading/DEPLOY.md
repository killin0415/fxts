# Deploying

How to run `tradingd` against a PostgreSQL server and a message queue you already
operate. The compose stack in `compose.yaml` is a development convenience — one
Postgres container, one broker container, a one-shot that creates topics at the
contract's partition counts. Everything in that file is replaceable: the process needs
exactly two dependencies, and it creates its own tables.

What is verified here was run on 2026-11-24 against the local stack — `postgres:17` with
single-node Redpanda (auto topic creation disabled) and, separately, a Pulsar 4.0.4
standalone — and the commands are the ones that produced the quoted output.

## What the process needs

| | |
|---|---|
| One binary | `go build ./cmd/tradingd`. The Kafka and Pulsar clients are both compiled in; `MQ_KIND` picks one at startup, so the artifact deployed to either broker is the same artifact. |
| A PostgreSQL it can write | `DATABASE_URL`, no default. The service applies `internal/repo/schema.sql` on every start (ADR-0007) and owns `accounts`, `orders`, `closes` and the private `balance_movements` receipts. |
| A broker it can produce to and consume from | `KAFKA_BROKERS` or `PULSAR_URL` plus `PULSAR_ADMIN_URL`, no default. Four topics plus three dead-letter topics, listed below. The service asks the broker whether they exist and refuses to start if one is missing; it never creates one (docs/adr/fxts_common/0003). |
| A clock that agrees with the senders | `CMD_MAX_AGE`, `CMD_MAX_SKEW` and `QUOTE_MAX_AGE` all compare received timestamps to this process's clock. |
| One port | `HOST:DEBUG_PORT`, serving `/healthz`, `/readyz`, `/metrics`, `/debug/pprof/`. Nothing trades on it. |

With `MQ_KIND`, the broker endpoints or `DATABASE_URL` missing, the process exits at
startup rather than guessing — a trading service that looks healthy while writing
nothing is worse than one that is not running.

Build it from a pinned commit and record that commit in your deployment metadata: the
wire contract is versioned (`docs/fxts_common/MESSAGES.md`, "Versioning") and this binary refuses
what it cannot parse instead of guessing at a newer sender.

**Upgrade boundary for balance receipts.** Pause balance command producers and
drain old consumers through their committed offsets before switching writers.
Start the new fleet against the same database; startup creates the receipt table.
Do not run mixed old/new trading writers or reset offsets across the cutover:
commands applied by an old writer have no receipt. Keep receipts in backups
alongside their account rows; do not truncate them during failover.

## Pointing it at an existing PostgreSQL

### Pick a database or a schema it owns

Trading's three table names are generic, and `schema.sql` uses `CREATE TABLE IF NOT
EXISTS`: it will not reconcile a table that already exists with a different shape, and
it will never drop anything. So the rule is that whatever `search_path` resolves to
must be either empty of those names, or already trading's own.

The failure when that rule is broken is loud, and it happens at startup rather than on
the first command — both of these are real outputs from a database where `accounts`
belonged to something else:

```
ERROR startup failed err=repo: apply schema: ERROR: must be owner of table accounts (SQLSTATE 42501)
ERROR startup failed err=repo: apply schema: ERROR: column "user_id" does not exist (SQLSTATE 42703)
```

**A dedicated database** — the simplest thing, and the shape `docs/fxts_trading/DATABASE.md` assumes.
Trading never validates a `user_id` it receives and has no foreign key reaching outside
its own tables (ADR-0009), so keeping it in its own database is the only thing that
keeps that promise true.

```sql
CREATE ROLE fxts_trading_app LOGIN PASSWORD '…';
CREATE DATABASE fxts_trading OWNER fxts_trading_app;
```

`DATABASE_URL=postgres://fxts_trading_app:…@db-host:5432/fxts_trading?sslmode=require`

A role that owns the database can create tables in `public`, because on PostgreSQL 15+
`public` is owned by `pg_database_owner` — verified on 17, where that same role
attempting the same write in a database it does not own gets
`ERROR: permission denied for schema public`. So for a shared database:

**A dedicated schema** — same service, on a database shared with other applications:

```sql
CREATE ROLE fxts_trading_app LOGIN PASSWORD '…';

-- In the database trading will use, run as that database's owner:
CREATE SCHEMA trading AUTHORIZATION fxts_trading_app;
```

`CREATE SCHEMA` needs `CREATE` on the database, so either run it as the database's owner
once, or `GRANT CREATE ON DATABASE … TO fxts_trading_app` and let whoever deploys create
it. Owning the schema is enough from then on: it is what lets the app role create and
alter its own tables, without `CREATE` on `public` and without a second application
being able to alter them.

Put the schema in the DSN, since `schema.sql` does not qualify its own names:

```
DATABASE_URL=postgres://fxts_trading_app:…@db-host:5432/fxts_trading?options=-c%20search_path%3Dtrading
```

URL-encode the space (`%20`) and the `=` (`%3D`), or the parameter arrives split.
Verified end to end on PostgreSQL 17 with a schema created this way by the database
owner: the three tables appeared in it owned by the app role, `balance` and `quota` as
`numeric`, and a 619-command run reconciled exactly — 350 orders + 249 closes + 20 seeded
accounts = the 619 published, with the invariant query in `docs/fxts_trading/DATABASE.md` returning no
rows.

**TLS and authentication** are the DSN's business, not the service's: `sslmode`,
`scheme`, `service`, `.pgpass` and the standard `PG*` variables are read by pgx. The
server side is ordinary `pg_hba.conf` — `hostssl … scram-sha-256` is enough.

### Size the pool against the server

`DB_MAX_CONNS` is the pool ceiling per instance (default 16; `MinConns` 2, connections
recycled every 30 minutes and retired when idle for 5). Nothing one instance does needs
many connections at once — a partition worker runs one transaction at a time, and there
are two of them — so the ceiling is headroom rather than a working set. What has to be
planned is the instances together staying under Postgres' own limit:

```
Postgres max_connections ≥ instances × DB_MAX_CONNS + headroom for operators and monitoring
```

`fxts_trading_db_acquire_waits_total` climbing while `fxts_trading_db_connections{state="max"}` sits at
the ceiling means the pool is the bottleneck; the fix is either more connections or
fewer instances, and `docs/fxts_trading/DATABASE.md` explains the trade.

**A connection pooler in front of Postgres needs one extra setting.** pgx prepares and
caches statements by default, which is per-session state a transaction-mode pooler does
not preserve. Either deploy straight to Postgres, or use a pooler in session mode, or
turn prepared statements off in the DSN:

```
DATABASE_URL=postgres://…/fxts_trading?default_query_exec_mode=simple_protocol
```

That value is read by pgx (`cache_statement`, `cache_describe`, `describe_exec`, `exec`,
`simple_protocol`). The verified run above used it together with the dedicated schema
and `COPY` into `orders` worked, so no part of the apply path depends on the statement
cache.

### Server settings that can break it

The service sets no session timeouts of its own, so a cluster-wide setting applies to
it:

| Setting | What to make sure of |
|---|---|
| `statement_timeout` | Not below `TX_TIMEOUT` (default 5s). A batch transaction killed at 2s turns every flush into a rollback plus a drain, one transaction per command. |
| `idle_in_transaction_session_timeout` | Above `TX_TIMEOUT`. The service holds locks across a few statements on purpose. |
| `lock_timeout` | Leave unset. A lock wait is what makes two workers racing one account serialize correctly; timing it out converts a wait into a rollback. |
| `max_connections` | Sized as above; `DB_MAX_CONNS` is not a suggestion to the server. |

There is also a hard backstop inside the service that no environment variable moves:
`repo.ApplyTimeout` is 5 seconds, and it bounds the transaction from below the engine.
Raising `TX_TIMEOUT` above 5s therefore has no effect — repo's own deadline
fires first.

### What to watch in the database

`docs/fxts_trading/DATABASE.md` has the invariant query — `quota = balance − Σ(open margins)` — and
no rows is the only acceptable answer. Run it as a post-deploy check and as a periodic
check; a row means this service moved one column and not the other, which is a bug to
fix, not a state to repair by hand.

Nothing is deleted. `accounts` and `orders` are current state, `closes` is history, and
the only growth is positions ever opened. `docs/fxts_trading/DATABASE.md`, "Retention" records that
no retention decision exists yet — decide it in a new ADR before a long-lived
deployment makes it for you.

### Grant the readers their reads

Two services read this database through views and roles, and neither writes anything
(`docs/adr/fxts_trading/0012`, `docs/adr/fxts_trading/0013`). The views are created by `schema.sql` at startup, so
the grants run after trading has started at least once:

```bash
psql 'postgres://fxts_trading_app:…@db-host:5432/fxts_trading' \
  -f backend/fxts_trading/scripts/readonly-role.sql
```

That creates:

| Role           | Privileges                                                                    |
| -------------- | ----------------------------------------------------------------------------- |
| `fxts_gateway` | `CONNECT`, `USAGE`, `SELECT` on `gateway_accounts`, `gateway_orders`, `gateway_closes` |
| `fxts_risk`    | `CONNECT`, `USAGE`, `SELECT` on `gateway_accounts`, `gateway_orders` only      |

Neither gets SELECT on `accounts`, `orders` or `closes`, and neither gets a write
privilege anywhere. The views run as their owner (`security_invoker = false`), which is
the only reason that is possible on PostgreSQL 17, where views default to invoker
semantics. The risk engine is not given `gateway_closes` because a close's post-state
arrives for it on `fx.trades` (ADR-0013).

In a dedicated-schema deployment, point the grants at that schema and give each role
`USAGE` on it:

```sql
GRANT USAGE ON SCHEMA trading TO fxts_gateway;
GRANT SELECT ON trading.gateway_accounts, trading.gateway_orders,
                trading.gateway_closes TO fxts_gateway;

GRANT USAGE ON SCHEMA trading TO fxts_risk;
GRANT SELECT ON trading.gateway_accounts, trading.gateway_orders TO fxts_risk;
```

Verify each one the way its own service will see it — as the role, on the views, on
what it must not reach, and then a table no reader may reach:

```
psql 'postgres://fxts_gateway:…@db-host:5432/fxts_trading' -c 'SELECT count(*) FROM gateway_accounts'
psql 'postgres://fxts_gateway:…@db-host:5432/fxts_trading' -c 'SELECT count(*) FROM accounts'
psql 'postgres://fxts_risk:…@db-host:5432/fxts_trading'    -c 'SELECT count(*) FROM gateway_orders'
psql 'postgres://fxts_risk:…@db-host:5432/fxts_trading'    -c 'SELECT count(*) FROM gateway_closes'
psql 'postgres://fxts_risk:…@db-host:5432/fxts_trading'    -c 'SELECT count(*) FROM orders'
```

The last three must fail with `permission denied`. If any succeeds, a role has more than
its read contract gives it — and for `gateway_closes` that is not merely wide, it is a
second path to a balance that `fx.trades` already carries.

## Pointing it at an existing Kafka or Redpanda

Topics and partition counts are contract, not configuration (`docs/fxts_common/MESSAGES.md`,
"Topics"):

| Topic | Partitions | Key | Trading's role | Subscription |
|---|---|---|---|---|
| `fx.orders` | 6 | `account_id` | consumes | shared — `GROUP_ORDERS` |
| `fx.accounts` | 6 | `account_id` | consumes | shared — `GROUP_ACCOUNTS` |
| `fx.quotes` | 1 | `symbol` | consumes | **per instance** — `GROUP_QUOTES` |
| `fx.trades` | 6 | `account_id` | produces | — |
| `fx.orders.dlq` | 1 | as received | produces | — |
| `fx.accounts.dlq` | 1 | as received | produces | — |
| `fx.quotes.dlq` | 1 | as received | produces | — |

Names are configurable (`TOPIC_*`), so an existing cluster can use its own naming; the
dead-letter topic is always `<command topic>.dlq` derived from whatever name you set.

**Create the topics yourself, with those counts, and turn auto-creation off.** A topic
created by a client's metadata fetch has one partition, which caps throughput silently
and makes a same-account race impossible to reproduce. Redpanda:

```bash
rpk cluster config set auto_create_topics_enabled false
rpk topic create fx.orders fx.accounts fx.trades --partitions 6 --replication-factor 3
rpk topic create fx.quotes fx.orders.dlq fx.accounts.dlq fx.quotes.dlq --partitions 1 --replication-factor 3
```

Ask for the replication factor as well as the partitions. Every produce in this family waits
for every replica still in sync (`backend/fxts_common/README.md`, "What a publish promises"),
and on a one-replica topic the leader is the entire in-sync set. The wait is fixed for every
producer here; the factor is the operator's choice, and it is what makes that wait mean
anything about surviving a leader loss.

The producer does not ask the broker to create anything: it refuses to start when a
topic it needs is missing (`docs/adr/fxts_common/0003`), so a missing dead-letter topic
is a startup failure rather than a dropped message. Before that gate existed, a missing
`fx.quotes.dlq` showed up exactly once, like this verified run:

```
ERROR dead-letter publish failed, message dropped topic=fx.quotes code=VALIDATION key=garbage err=UNKNOWN_TOPIC_OR_PARTITION
```

The partition does not stall — the message is acknowledged and its lag stayed at zero —
but the payload is dropped rather than parked, and that condition is a log line and not
a counter (`fxts_trading_dlq_published_total` only counts successes). Pre-create the `.dlq`
topics, and alert on `dead-letter publish failed`.

**The quotes subscription is per instance, and the default is a hostname.** Broadcast on
Kafka is one consumer group per instance, named `fxts-trading-quotes-<INSTANCE_ID>` and
`INSTANCE_ID` defaults to the hostname. Two instances that resolve the same hostname
are then one group, and on a single-partition `fx.quotes` only one of them receives each
price batch: the other holds no prices at all. Set `INSTANCE_ID` (or `GROUP_QUOTES`) to
something unique per process — a task id, a container id, a sequence — whenever more
than one instance runs.

Verified on 2026-11-24 with two instances on one machine forced into the same
`GROUP_QUOTES`. The priced one answered its share of commands normally, with
`fxts_trading_quote_symbols 8`. The unpriced one: `fxts_trading_quote_symbols 0`, not one `PLACE_ORDER`
or `CLOSE_ORDER` accepted, 569 refusals under `NO_QUOTE` — and `/healthz` answering 200
on both. It still accepted `CREATE_ACCOUNT` commands, because those need no price, which
is what makes this the one configuration mistake that can leave an instance looking
healthy while refusing every trade.

Command topics subscribe from the tail (a replay of old commands produces nothing but
`STALE_COMMAND` rejections); the quotes subscription starts from the earliest offset, so
a new instance is priced before its first command. Offsets are committed manually, only
after the transaction committed (ADR-0001), so auto-commit stays off — there is nothing
to configure, and `DisableAutoCommit` is not a setting you can override from the broker.

Per-instance quote groups come and go as instances are replaced, and Kafka garbage
collects group offsets. For an ephemeral deployment, raise `offsets.retention.minutes`
or delete the retired group: a GC'd quote group re-reads `fx.quotes` from the earliest
offset, which is harmless for correctness — quotes are last-wins by timestamp — but it
is a full topic read.

**Durability.** Trading produces `fx.trades` with the same policy as the other two services —
every replica still in sync acknowledging, which one shared producer decides for the whole
family rather than this service choosing (`backend/fxts_common/README.md`, "What a publish
promises", and `docs/adr/fxts_common/0011`) — and it is only as durable as the replication
factor the topic was created with. On Pulsar the namespace's retention and the broker's ledger
defaults decide how long the events live (see "How long events live" below). Losing a status
event is not a correctness problem either way: the row is the record, and a consumer that lost
an event reconstructs the outcome from `orders` and `closes` using the ids its own commands
supplied (ADR-0008). Durability of the *command* topics is the same policy and the same
operator's replication factor — the gateway and the risk engine produce through this one
adapter and have no `acks` of their own to decide — and retention there must keep messages
longer than your recovery window, because offsets are committed only after the transaction
committed (ADR-0001).

## Pointing it at an existing Pulsar

`MQ_KIND=pulsar` with `PULSAR_URL=pulsar://broker:6650` and
`PULSAR_ADMIN_URL=http://broker:8080`. The admin endpoint is not optional: it is how the
startup gate learns whether the topics exist, and the Pulsar client offers no client-side
way to decline a topic that would otherwise be conjured with the namespace's topic type
(docs/adr/fxts_common/0002, docs/adr/fxts_common/0009). Topic names go to the client
verbatim, so the tenant and namespace are part of the name you configure, and the
dead-letter topic follows it:

```
TOPIC_ORDERS=persistent://fx/trading/fx.orders   # dead-letters to the same name + ".dlq"
```

The topic contract is the table above with Pulsar names on it: `fx.trades` produced with
`account_id` as the key, `fx.quotes` one partition, one `.dlq` per command topic.

Command topics use a `Key_Shared` subscription keyed by `account_id`, which routes one
account's commands to one consumer. Key_Shared ordering is best-effort across a
rebalance, and that is deliberate: the database guard decides what a close means, not
the subscription (ADR-0002). Command subscriptions start at `latest`, quotes at
`earliest`, and acknowledgements are manual and post-commit, as on Kafka.

There is no `Broadcast` subscription type in the Go client — the client offers
`Exclusive`, `Shared`, `Failover` and `KeyShared` — so quotes fan out the way they do on
Kafka: a subscription name that only this instance uses. Same consequence, `INSTANCE_ID`
must be unique per process. Verified with two instances against `fx.quotes` partitioned at
one: each answered `fxts_trading_quote_symbols 8`, and `topics subscriptions` listed exactly the
two cursors those instances owned.

Everything below was verified on 2026-11-24 against a Pulsar 4.0.4 standalone, with the
same PostgreSQL and the same load generator as the Kafka runs; what those runs measured is
in `docs/fxts_trading/MEASUREMENT.md`, "The same runs against Pulsar".

### Create the tenant, namespace and topics first

Auto-creation is enabled by default (`allowAutoTopicCreation=true`,
`allowAutoTopicCreationType=non-partitioned`), and a partitioned topic's partition count
cannot be changed after it exists. So the Kafka rule applies here with two extra steps —
create everything, then set the namespace's two policies: auto-creation off, and inactive
deletion off, because the broker deletes topics nobody subscribes to and a dead-letter topic
is exactly that:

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
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.orders.dlq -p 1
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.accounts.dlq -p 1
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.quotes.dlq -p 1
pulsar-admin --admin-url http://broker:8080 namespaces set-auto-topic-creation \
  --disable fx/trading
pulsar-admin --admin-url http://broker:8080 namespaces set-inactive-topic-policies \
  -d -m delete_when_no_subscriptions -t 60s fx/trading
```

The last two lines are the namespace's two policies, and both were read back after this run:
`{"allowAutoTopicCreation": false, "topicType": "non-partitioned"}` and
`{"inactiveTopicDeleteMode": "delete_when_no_subscriptions", "maxInactiveDurationSeconds":
60, "deleteWhileInactive": false}`. The second one is why the list survives; without it the
broker removes topics nobody has subscribed to, as the deletion policy below explains. What
this produced on a fresh namespace was 22 partition names — six each of `fx.orders`,
`fx.accounts`, `fx.trades`, and one each of `fx.quotes` and the three `.dlq` topics, each
listed as `…-partition-0`.

Every one of them partitioned, including the single-partition topics: a partitioned
topic's partition count is the one thing nobody can change after it exists, and
auto-creation only ever makes the non-partitioned kind. `topics create` is the wrong
command here even when the partition count is 1, and `topics list` shows the difference —
partitioned topics appear as `…-partition-0`, `…-partition-1`, and so on. Partitioning is
not what keeps a topic alive; the deletion policy below is.

The `--profile pulsar` compose stack runs this same recipe for `public/default`: a
`pulsar-topics` one-shot creates the seven topics at those counts, sets the two policies
on that namespace, and prints the readback and the topic list. It runs only once the
broker's healthcheck passes, and it is idempotent the way the Kafka one-shot is — an
existing topic is left alone and a topic at the wrong count is reported with what to
delete, because its messages are not the one-shot's to overwrite. Verified on 2026-11-27
against the `latest` image, 22 names again, no warnings, and the four topics nobody
subscribes to still listed 75 seconds later, past the 108 s at which the same topics
under the defaults were gone. Its warnings name the delete command below rather than a
generic "delete it", because the plain delete answers 409 for a partitioned topic.

That image is Pulsar 5.0.1 rather than the 4.0.4 the runs above were made on, and six
things had moved:

- `pulsar admin …` has never been a command — `pulsar` is the broker launcher and
  `pulsar-admin` is the CLI. It is why the compose healthcheck failed every attempt and
  the container read `unhealthy` on a broker that was answering every request.
- The CLI has no `namespaces get`. The readback is `namespaces policies <ns>`, and
  auto-creation appears there as `autoTopicCreationOverride` with `allowAutoTopicCreation`
  inside it, not as the flat object quoted above.
- `PUT /admin/v2/persistent/…/partitions/N` answers 404 — including for a topic that
  already exists at that count — and `/admin/v3` serves no topic endpoints at all. So
  partition creation comes from the CLI, while existence reads stay on
  `GET …/partitions`, which is the endpoint the startup gate uses and still answers.
  Deletion, at least, is a REST call: `DELETE …/partitions?force=true` answers 204.
- A partitioned topic is deleted with `topics delete-partitioned-topic`, not `topics
  delete`: the latter answers 409, `is a partitioned topic, instead of calling
  delete-partitioned-topic`, and the CLI **exits 0 anyway**. Nothing downstream can tell
  that the delete did not happen, so a script that deletes topics decides by reading
  `GET …/partitions` afterwards rather than by exit status.
- `/admin/v2/brokers/health` answers `ok` when the broker is fully initialized, which is
  what a healthcheck should be asking. `/admin/v2/clusters` answers `["standalone"]` from
  the configuration store and says nothing about the broker process.
- `pulsar-admin` defaults to `http://localhost:8080`, which in a one-shot container is
  that container. Every administrative call in the stack passes `--admin-url`.

What auto-creation actually does, measured rather than assumed:

- Subscribing to a topic that does not exist creates it **non-partitioned**. A `fx.quotes`
  left to auto-creation reports `"partitions" : 0`, and one partition is the throughput
  ceiling you will not notice. `fx.trades` does not exist until the first publish, so a
  deployment expecting six partitions of results silently gets one.
- With auto-creation disabled, a missing command topic stops the process at startup, which
  is the right outcome:

  ```
  ERROR startup failed err=pulsar: subscribe persistent://fx/trading/nope.orders as fxts-trading-orders: TopicNotFound
  ```

  exit 1, and the topic is not created.
- A missing `.dlq` is not fatal, and it is the same failure as Kafka's
  `UNKNOWN_TOPIC_OR_PARTITION`: the poison message is acknowledged and dropped, not parked.

  ```
  ERROR dead-letter publish failed, message dropped topic=persistent://fx/trading/fx.orders code=VALIDATION key=poison err=pulsar: producer for persistent://fx/trading/fx.orders.dlq: TopicNotFound
  ```

  `fxts_trading_dlq_published_total` counts successes only, so alert on the log line.
- `pulsar-admin` has no `produce` command, so checking where a poison message lands needs
  a client: publish bytes that are not a valid envelope to a command topic, then read the
  parked copy with `topics peek-messages -n 1 --subscription probe <dlq topic>-partition-0`.
  The partition suffix is not optional — peeking a partitioned topic by its partitioned
  name is refused outright, `Peek messages on a partitioned topic is not allowed`. The
  command needs a subscription name and leaves a cursor behind. What came back for one
  garbage message: the payload unchanged, and properties `error_code=VALIDATION`,
  `error` and `source_topic`, with `fxts_trading_dlq_published_total` at 1.

### Producers are per topic, so a topic that appears later is used

Producers are created on first use, one per topic name, rather than at startup: that is
what lets `fx.trades` and each `.dlq` be addressed by name without making a broker round
trip a startup dependency. The client closes a producer whose topic the broker reports
gone — `Topic not found, stop reconnecting, close the producer` — and every send after
that fails with `ProducerClosed`, so a closed producer is dropped and a fresh one built on
the next send. Two verified consequences:

- A dead-letter topic created after the failure is used from the next message onward. With
  auto-creation off and `fx.orders.dlq` deleted, one poison message produced the `ERROR`
  above and no counter; restoring auto-creation and publishing a second poison message
  dead-lettered it immediately — `fxts_trading_dlq_published_total{topic="persistent://fx/trading/fx.orders"} 1`.
  The topic Pulsar created for the purpose was non-partitioned (`"partitions" : 0`), which
  is another reason to pre-create them.
- A deleted result topic costs events, not rows. With `fx.trades` deleted mid-run at
  200 cmd/s, tradingd logged 525 `produce failed, events dropped` lines and
  `fxts_trading_produce_failures_total` reached 1 258, while `orders` took 1 898 rows and `closes`
  1 701 — the database never noticed. Recreating the topic stopped the failures at once:
  the last failure line was at the moment the topic existed again, and no `ProducerClosed`
  line appeared at all. While it was missing, every send attempted to build a producer, so
  one lookup per event is what a missing `fx.trades` costs the broker.

Recreating a partitioned topic deliberately, with auto-creation off, is the only way to get
six partitions back: `topics delete-partitioned-topic -f` then
`topics create-partitioned-topic … -p 6`. Deleting one and letting auto-creation put it
back yields a single-partition topic under the same name. Both commands are needed, not
just the second: when the broker had already removed the partitions of a topic,
`create-partitioned-topic` alone answered `Partitioned topic already exists` while
`topics stats …-partition-0` said the partitions did not exist — see the deletion policy
below for the whole of that failure.

### Nothing consumes a dead-letter topic, so the broker deletes it

The defaults are `brokerDeleteInactiveTopicsEnabled=true`,
`brokerDeleteInactiveTopicsMode=delete_when_no_subscriptions`, checked every
`brokerDeleteInactiveTopicsFrequencySeconds=60`. A topic nobody subscribes to is therefore
eligible for deletion, and that is the normal state of a `.dlq` topic — tradingd only
produces to them. Auto-creation only ever makes a topic nobody subscribed to, so a `.dlq`
topic that Pulsar created for you is one the broker is free to remove again.

Four probe topics, none of them ever subscribed and none holding a message, in one
namespace with the defaults and one with retention set, measured on 2026-11-24:

| Namespace | non-partitioned | partitioned at 1 |
| --- | --- | --- |
| retention `null` | gone by 108 s — `topics stats` answers `Topic … not found` | gone by 270 s — `Topic partitions were not yet created` |
| retention 24 h (`set-retention -t 24h -s -1`) | still there at 792 s | still there at 792 s |

So partitioning buys a topic a few minutes, not immunity: the three `.dlq` topics a
deployment pre-creates at one partition were gone from `topics list` inside half an hour of
the run that used them. Three ways to keep them, in the order you should reach for them:
give the namespace retention (which also decides how long events live, below), consume the
dead-letter topics so a cursor exists, or switch inactive deletion off for that namespace:

```bash
pulsar-admin --admin-url http://broker:8080 namespaces set-inactive-topic-policies \
  -d -m delete_when_no_subscriptions -t 60s fx/trading
```

That command reads back as `{"inactiveTopicDeleteMode": "delete_when_no_subscriptions",
"maxInactiveDurationSeconds": 60, "deleteWhileInactive": false}`, and it is what held: two
more probes in a namespace with retention `null` and that policy were still listed and
still stats-able at 374 s, past the 108 s and 270 s at which the same two topics were
removed where the defaults applied. Retention keeps everything acknowledged for its window,
which is a disk decision wearing a different hat; `-d` stops only the deletion.

The check is `topics stats <partitioned name>-partition-0`, not the metadata. After the
broker had removed the partitions of `fx.orders.dlq`,
`get-partitioned-topic-metadata` still answered `{"partitions" : 1, "deleted" : false}`
while `topics stats persistent://fx/trading/fx.orders.dlq-partition-0` answered
`Topic partitions were not yet created`, and `topics create-partitioned-topic` refused to
put it back: `HTTP 409 {"reason":"Partitioned topic already exists"}`, with no `--force` to
override it. Recreating it is two commands, and it took 5 s:

```bash
pulsar-admin --admin-url http://broker:8080 topics delete-partitioned-topic -f \
  persistent://fx/trading/fx.orders.dlq
pulsar-admin --admin-url http://broker:8080 topics create-partitioned-topic \
  persistent://fx/trading/fx.orders.dlq -p 1
```

The service notices in the same shape either way: a missing dead-letter topic is not fatal,
it is the dropped-message `ERROR` above, which looks like a validation problem and is
actually a missing parking place. A cursor keeps a topic alive, which is why the one `.dlq`
that `peek-messages` had touched stayed.

### How long events live

The verified namespace had no retention and no message TTL (`namespaces get-retention` and
`namespaces get-message-ttl` both answered `null`), and the broker's defaults are
`defaultRetentionTimeInMinutes=0` and `defaultRetentionSizeInMB=0`. A cursor keeps the
messages its subscription has not read, so an attached consumer loses nothing; nothing is
kept for a consumer that has already acknowledged, unless the namespace says otherwise.
Retention is therefore the lever for a `fx.trades` consumer that wants to replay:

```bash
pulsar-admin --admin-url http://broker:8080 namespaces set-retention \
  -t 24h -s -1 fx/trading
```

Two traps in that command, both measured against 4.0.4: `-t` takes **seconds** or a unit
suffix, not minutes, so `-t 1440` sets 24 minutes and reads back as
`"retentionTimeInMinutes" : 24`; and `-s 0` is refused outright —
`Invalid retention policy: Setting a single time or size limit to 0 is invalid…` — where
`-s -1` means unlimited size. `namespaces remove-retention fx/trading` puts the policy back
to `null`.

How many copies of a message the cluster keeps is not a namespace setting here:
`namespaces get-persistence` answered `null`, so the broker's ledger defaults decide. That is
the Pulsar counterpart of the ack note in the Kafka section, with nothing for a producer to set:
`pulsar-client-go` exposes no durability field, so unlike acks this is not something the shared
adapter decides, and ADR-0008 covers a lost status event either way.

### Retire quote cursors when you retire instances

Every per-instance quote subscription is a cursor on `fx.quotes`. Nine instances in one
session left nine cursors, each holding 95 messages of backlog, and nothing was expiring
it: message TTL and retention were unset on the namespace (`namespaces get-message-ttl`
and `namespaces get-retention` both answered `null`). Delete a cursor when its instance is
gone:

```bash
pulsar-admin --admin-url http://broker:8080 topics unsubscribe \
  -s fxts-trading-quotes-instance-3 persistent://fx/trading/fx.quotes
```

It refuses while a consumer is attached — `Subscription has active connected consumers` —
which is the check that the process is really gone. `-f` disconnects and deletes, but do it
after the process has stopped: forcing it while the instance is running deletes the cursor
and tradingd re-subscribes a moment later, so the cursor is back in the listing and the
instance you thought was retired is still consuming. Pass the partitioned name for a
partitioned topic — `persistent://fx/trading/fx.quotes`, not `…-partition-0`. The listing
is the whole check: `topics subscriptions persistent://fx/trading/fx.quotes` should name
exactly the running instances.

Retiring the last cursor also hands the topic to the deletion policy above. On a namespace
that kept the defaults, the moment the last cursors on `fx.quotes` and `fx.trades` were
removed both topics went: `fx.quotes-partition-0` and six `fx.trades` partitions were gone
from `topics list` about 24 minutes later and had to be re-created partitioned, at
`-p 1` and `-p 6`. That is the cost of retiring instances on a namespace without
`deleteWhileInactive=false`.

The client logs through the process logger, so `LOG_LEVEL` covers its connection lifecycle
too: the verified Pulsar runs at `LOG_LEVEL=warn` produced no log lines at all while
answering every command, and `debug` prints a line per read and write.

## How many instances

Each instance runs one partition worker per command topic — two of them — and a shared
group splits each topic's 6 partitions across the instances that are up. So 6 partitions
means 6 instances is the useful ceiling for command work: a seventh owns no partition and
still consumes every quote. There is no coordination between instances and
no per-account state in any of them, so instances are interchangeable and Postgres is
what serializes them (ADR-0002) — which is also why adding instances does not reduce
database time per transaction; see `docs/fxts_trading/MEASUREMENT.md`.

A restart is not an event: `SIGTERM` gives engines 10 seconds to finish the commands
they have already read, anything unacknowledged is replayed, and a replayed id is
answered from the stored row instead of re-executed (ADR-0001). Roll from the old
instance to the new one whenever you like; expect duplicate `fx.trades` events for the
commands that were in flight, which a consumer must tolerate anyway.

## The whole environment

Everything the process reads. Nothing guessable has a default; everything tunable does.

| Variable | Default | What it changes |
|---|---|---|
| `MQ_KIND` | — | `kafka` or `pulsar`. Fatal if unset or misspelled. A named kind is checked against the endpoints that kind needs, even for a process that needs no broker. |
| `KAFKA_BROKERS` | — | Comma-separated seed brokers. |
| `PULSAR_URL` | — | Pulsar service URL. |
| `PULSAR_ADMIN_URL` | — | Pulsar's HTTP admin endpoint. Required under `MQ_KIND=pulsar` because that is the only way to ask whether the topics exist before connecting (`docs/adr/fxts_common/0009`). |
| `DATABASE_URL` | — | libpq-style DSN; TLS, pooler and exec-mode options go here. |
| `DB_MAX_CONNS` | 16 | Pool ceiling per instance. |
| `TOPIC_ORDERS` / `TOPIC_ACCOUNTS` / `TOPIC_QUOTES` / `TOPIC_TRADES` | `fx.orders` … | Topic names; `.dlq` is derived from the command topics. |
| `GROUP_ORDERS` / `GROUP_ACCOUNTS` | `fxts-trading-orders` / `-accounts` | Shared subscriptions; every instance uses the same names. |
| `GROUP_QUOTES` | `fxts-trading-quotes-<INSTANCE_ID>` | Must be unique per instance. |
| `INSTANCE_ID` | hostname | Names this instance. Set it when more than one runs. |
| `BATCH_MAX_MSGS` | 100 | Commands per flush. Also the broker's per-poll cap. |
| `BATCH_MAX_AGE` | 5ms | The deliberate latency cost of batching: how long a batch waits for more work. |
| `QUEUE_MAX_MSGS` | 1000 | How much command work may wait between the broker and a partition worker, counted in messages: `QUEUE_MAX_MSGS / BATCH_MAX_MSGS` polls of at most `BATCH_MAX_MSGS` records each. Full stops the poll loop, so pressure shows up as consumer lag, not memory. The worker's own queue is ten batches (`10 × BATCH_MAX_MSGS`) and is not a knob. |
| `QUOTE_QUEUE_MAX` | 512 | The quote consumer's per-poll cap, and the same bound in jobs on its waiting queue. Quotes are applied straight into the price cache and acknowledged, so nothing accumulates: a price not newer than the one held is discarded there, last-wins, which is why the quote path never blocks on a queue. |
| `QUOTE_MAX_AGE` | 1s | Older than this is `QUOTE_STALE`. |
| `CMD_MAX_AGE` | 30s | Older than this is `STALE_COMMAND`. |
| `CMD_MAX_SKEW` | 5s | Further ahead than this is `FUTURE_TIMESTAMP`; a future-stamped quote batch is dropped. |
| `TX_TIMEOUT` | 5s | One batch transaction. Above 5s it is clamped by `repo.ApplyTimeout`. |
| `RETRY_ATTEMPTS` | 3 | Infrastructure retries before a command is answered `FAILED`. Business refusals are never retried. |
| `HOST` / `DEBUG_PORT` | `0.0.0.0` / `8081` | The operational port: `/healthz` (liveness), `/readyz`, `/metrics`, `/debug/pprof/` (`docs/adr/fxts_trading/0016`). |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error`. |

Configuration comes from the process environment and nothing else: the binary never opens
`.env`. That file is a local convenience the scripts source with `set -a; . ./.env`, and
sourcing it *overwrites* whatever you exported in that shell — so an exported variable
only wins if you do not source the file. Under systemd, use `EnvironmentFile` and keep the
two apart.

## Clocks are part of the deployment

Every freshness decision compares a received nanosecond timestamp to this process's
clock. NTP (or chrony) on every host running `tradingd`, and on the hosts running the
gateway and the quote publisher. What skew looks like:

| Symptom | Cause |
|---|---|
| `fxts_trading_rejections_total{code="FUTURE_TIMESTAMP"}` growing | This clock is behind the senders by more than `CMD_MAX_SKEW`. |
| `fxts_trading_rejections_total{code="STALE_COMMAND"}` growing | This clock is ahead of the senders by more than `CMD_MAX_AGE`. |
| `fxts_trading_rejections_total{code="QUOTE_STALE"}` growing while `fx.quotes` has no lag | This clock is ahead of the publisher, or the publisher has stopped. `fxts_trading_quote_symbols` distinguishes them: a symbol count that fell means the feed. |

## Running it under systemd

```ini
[Unit]
Description=fxts trading service
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=fxts-trading
EnvironmentFile=/etc/fxts/tradingd.env
ExecStart=/usr/local/bin/tradingd
Restart=always
RestartSec=2s
TimeoutStopSec=15s
MemoryMax=2G

[Install]
WantedBy=multi-user.target
```

`TimeoutStopSec` above the 10-second shutdown budget, so the process is not killed while
it is still committing; if it is, the work it had read stays unacknowledged and is
replayed, which is safe but noisy.

Keep `HOST` on an internal interface. `/debug/pprof/` is on the same port as `/healthz`
on purpose — it is the first thing you want when a batch is behaving oddly — and it is
not something to publish to a network you do not control.

## Verifying a deployment

In order, each one checking something the previous one cannot:

1. `curl -fsS http://HOST:DEBUG_PORT/healthz` — 200 means the process is running. It
   is liveness and nothing more (`docs/adr/fxts_common/0006`): a process that started
   has already passed the checks that matter, because it exits at startup on a
   dependency it cannot reach. `curl -fsS http://HOST:DEBUG_PORT/readyz` is the one
   that answers 503 until the database is reachable, the schema has applied and the
   broker clients are built — which is what
   `backend/fxts_trading/scripts/measure.sh` waits on.
2. `curl -s http://HOST:DEBUG_PORT/metrics | grep '^fxts_'` — counters exist, and
   `fxts_trading_quote_symbols` is above zero once anything has been published on the quote
   topic. It starts at zero on an empty quote topic — a fresh `fx.quotes` answered
   `fxts_trading_quote_symbols 0` and then `8` after one quote batch — so read it after step 3,
   not before. Zero with messages on the topic means the quote subscription is shared
   with another instance (see `INSTANCE_ID` above), and then every close is refused with
   `NO_QUOTE`.
3. Publish one command and one quote batch, and read the answer:
   `docs/fxts_common/MESSAGES.md` has the shape of both. One `OK` on `fx.trades` proves
   the whole path — decode, price, lock, guard, write, publish, ack.
4. Run the invariant query from `docs/fxts_trading/DATABASE.md`. No rows.
5. Check the broker: consumer lag for `fxts-trading-orders` and `fxts-trading-accounts`
   is near zero, and the group has the members you expect —
   `rpk group describe fxts-trading-orders --brokers …`. On Pulsar the same two facts come
   from the cursors: `pulsar-admin topics subscriptions persistent://fx/trading/fx.orders`
   lists one subscription and `topics stats` shows its `msgBacklog` per partition. On
   `fx.quotes` it should list exactly one cursor per running instance.
6. Prove the dead-letter path with one garbage message. The load generator cannot
   exercise it — `cmd/loadgen` only emits well-formed commands by design — so publish
   bytes that are not a valid envelope while an instance is running and read the
   parked copy:

   ```bash
   printf '{"command_id":"not-a-uuid","command_type":"PLACE_ORDER","source":"USER","timestamp":1}\n' \
     | podman exec -i fxts-trading-redpanda rpk topic produce fx.orders -k dead1 --brokers 127.0.0.1:9092
   podman exec fxts-trading-redpanda rpk topic consume fx.orders.dlq -n 1 --brokers 127.0.0.1:9092
   podman exec fxts-trading-redpanda rpk group describe fxts-trading-orders -t --brokers 127.0.0.1:9092
   ```

   The payload comes back unchanged with the three headers, and the group's lag stays
   at zero — this is what that demo produced on 2026-11-24:

   ```
   "key": "error_code", "value": "VALIDATION"
   "key": "error",      "value": "command_id is not a uuid"
   TOTAL-LAG              0
   ```

   On Pulsar there is no `rpk topic produce`, so publish bytes that are not a valid
   envelope with any client and read the parked copy with `topics peek-messages -n 1
   --subscription probe <dlq topic>-partition-0`. The same three properties came back
   (`error_code=VALIDATION`, `error`, `source_topic`) plus the original payload byte for
   byte, and `fxts_trading_dlq_published_total` moved to 1.

For a load test, `cmd/loadgen` publishes real commands and reads real answers: point it
at a staging cluster and a staging database. `backend/fxts_trading/scripts/measure.sh`
is destructive by
design — it deletes every topic, truncates the trading tables and kills any running
`tradingd` — so it belongs on a throwaway environment and never on production.

## The watch list

| Signal | What it means, and what to do |
|---|---|
| `fxts_trading_rejections_total{code=…}` | The primary signal (ADR-0010). One increment per answer published, not per attempt made, so the counter and the events on `fx.trades` are the same number. `INSUFFICIENT_QUOTA` and `ORDER_NOT_OPEN` are ordinary business answers; they cost the service nothing extra. A code that was not there yesterday is a contract problem, and `docs/fxts_common/MESSAGES.md` names every code. |
| `fxts_trading_quote_symbols` at 0 | This instance holds no prices, so every trade command it is given will be refused while account commands still succeed. Either its quote subscription is shared with another instance (`INSTANCE_ID`, above) or the feed has stopped. `fxts_trading_quote_discarded_total` moving at the same time points at the feed. |
| `fxts_trading_batch_rollbacks_total`, `fxts_trading_drain_items_total` | Anything above zero is a race between two workers, an assertion that failed inside one transaction, or an account-command failure. Since ADR-0010 a refusal is not a rollback, so sustained growth here is a fault, not load. |
| `fxts_trading_infra_failures_total` | Commands answered `FAILED` with `error_code=INTERNAL` after `RETRY_ATTEMPTS`; `fxts_trading_infra_retries_total` counts the attempts before that. Postgres or the broker is unreachable or timing out. Senders are told to retry these with the same ids. |
| `fxts_trading_produce_failures_total` | `fx.trades` publishes dropped. Not a correctness problem (ADR-0008) but clients waiting on answers will see them as one. On Pulsar the usual cause is the topic itself: deleted, or deleted-then-recreated as a single-partition topic by auto-creation. |
| log line `dead-letter publish failed` | A `.dlq` topic does not exist and the broker will not create it. On Kafka that is `UNKNOWN_TOPIC_OR_PARTITION`; on Pulsar it is `TopicNotFound`, and the usual cause is the broker's own inactive-topic deletion removing a dead-letter topic nobody consumes — which it does to partitioned topics too, within minutes of the last message (see the Pulsar section). Garbage is being dropped. Recreate the topic, and set the namespace's inactive-topic policy so it is not removed again; `topics stats …-partition-0` is how you tell "deleted" from "the metadata says it exists". |
| `fxts_trading_db_acquire_waits_total` | Pool starvation: raise `DB_MAX_CONNS` with `max_connections`, or run fewer instances. |
| `fxts_trading_queue_depth`, broker lag | The gauge is a partition worker's in-memory queue, by topic; when it fills, the worker stops taking work, the consumer stops polling that partition, and lag grows instead of memory. Lag with small batches means workers are starved; lag with full batches means they are behind. |
| `fxts_trading_command_latency_seconds` | Publish to `fx.trades`, for the commands that were answered `OK` — refusals are not timed, which is what makes this the clean latency signal. It is what the SLO is written against (p99 ≤ 50ms at 2 000 cmd/s) and the only latency number that includes queue time. |
| `fxts_trading_commit_stamps_failed_total` | Rows whose `commit_at` never landed. The commands they came from are durable and answered, so this is a measurement gap, not a money problem: it is what makes `orders.commit_at IS NULL` mean "the stamp was lost" rather than "the row is old". Growth means the post-commit stamp is failing — check Postgres availability and `TX_TIMEOUT` (`docs/adr/fxts_trading/0018`). |
| `fxts_trading_batch_age_seconds` near `BATCH_MAX_AGE` with tiny batches | The flush window is paying latency for work that never accumulated; lower `BATCH_MAX_MSGS` or accept a shorter `BATCH_MAX_AGE`. |

## What deployment cannot fix

Neither broker client takes credentials or TLS parameters: there is no SASL, no
`ssl://`, no token, and the Pulsar client is built with no `Authentication` either. The
transport has to be protected where it runs — a private network, a VPC, or a TLS-terminating
proxy in front of the broker — and Postgres TLS is the DSN's job. Everything else that is
deliberately absent is recorded in `docs/fxts_trading/ARCHITECTURE.md`, "What is deliberately not here".
