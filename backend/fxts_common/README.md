# fxts_common

The shared infrastructure and wire contracts for the `fxts_*` services:
`fxts_trading`, `fxts_risk`, and `fxts_gateway`.

It is a library, not a framework. Nothing here starts a process, owns a
database, decides an order, or tells a service what to do with a message. Each
service keeps its own `main()` and its own wiring, and imports the parts it
uses. A service that could not be deleted without touching this module has been
wired wrong.

The reason it exists is that the three services had written the same plumbing
three times and each version had quietly drifted: two spellings of one money
field, three definitions of a broker seam, `/healthz` meaning "ready" in one
service and "alive" in another. Drift between services is not a style problem
here — it is what makes a command one service sent and another service did not
believe it sent.

## Packages

Every package below but `membroker` is imported by at least one of the three
services. `membroker` has no importer: each service's unit tests drive the seam
with `broker.Job` and a fake producer written in that service's own tests, so an
in-memory broker is used only by this module's tests. A package that stops being
imported is deleted rather than kept (`docs/adr/fxts_common/0010`), so keeping
this one is a decision that ADR names rather than leaving implied.

| Package | What it owns |
|---|---|
| `wire` | The message contract: Command Envelope and payloads, quote batches, status events, money, error codes, sources, command types, topic names. |
| `broker` | The transport seam: `Producer`, `Consumer`, `Job`, `Handler`, `Message`, and the `Topics` set a gate confirmed exists. |
| `broker/kafka` | The franz-go adapter: batch-shaped jobs, offset commits, consumer groups, lag. |
| `broker/pulsar` | The pulsar-client-go adapter: shared and key-shared subscriptions, nacks, backlog, admin API. |
| `membroker` | An in-memory implementation of the seam: the seam's promises — topic verification, partition routing, commit, lag — written down where no broker is needed. No service imports it (`docs/adr/fxts_common/0010`). |
| `config` | `Platform`: the environment every service reads — broker kind and endpoints, instance id, debug port. Each service keeps its own domain settings in its own `internal/config`. |
| `env` | Reading the environment: defaulted values, required values, and a value that is present and wrong. |
| `logger` | The process-wide structured logger, one line per record, silent under `go test`. |
| `debug` | The operational port: `/healthz`, `/readyz`, `/metrics`, pprof. |
| `metrics` | The naming convention (`fxts_<service>_<metric>`) and the registry each service declares its numbers in. |
| `quote` | A last-wins price cache: clock-skew rules on the way in, feed-health questions on the way out. |
| `pguuid` | `uuid.UUID` ⇄ `pgtype.UUID`, including NULL both ways. |
| `itest` | The gate and the endpoints an integration test needs (`INTEGRATION=1`, `-tags integration`). |

`docs/fxts_common/MESSAGES.md` is the human-readable wire contract and the source of truth
for what is on the wire; `wire` is what enforces it. `GLOSSARY.md` at the repository root is
the shared vocabulary. Documentation lives in one tree at the root: `docs/<service>/` holds
the prose, `docs/adr/<service>/` holds the decisions, and a decision about this module is
written in `docs/adr/fxts_common/` rather than copied into a service's ADR tree.

## Using it

```bash
go get github.com/kurotail/fxts/backend/fxts_common@latest   # newest path-scoped tag; a service pins the tag it migrated on
```

A gitignored `go.work` at the repository root resolves the module to
`backend/fxts_common`, so a service here builds against the working tree. Without that
file a service builds against the tag its `go.mod` pins, fetched from the proxy — which is
what the command above does, and what any build outside this repository does.

A service composes the parts it needs in its own `main`:

```go
platform, err := config.LoadPlatform("risk")          // MQ_KIND, endpoints, instance id
verified, err := pulsar.Gate(ctx, platform.PulsarAdminURL, topics)
if err != nil { /* the topics must exist before this process starts */ }
consumer, err := pulsar.NewConsumer(pulsar.ConsumerOptions{ /* … */ })
return consumer.Start(ctx, func(ctx context.Context, job broker.Job) error {
    batch, err := wire.ParseQuoteBatch(job.Msgs[0].Value)
    // … decide, publish, then:
    return job.Commit()
})
```

Adapters are chosen where the process is built. `MQ_KIND` selects
`kafka` or `pulsar`; nothing in this module decides for a service, and no
business logic lives below the seam.

## What a publish promises

The ack policy is the one setting this module decides for all three services, because there is
no place for a service to decide it: one producer serves the gateway, the risk engine and
trading, and Kafka's acks are a client-level setting rather than a per-topic or per-service one.
`broker/kafka.NewProducer` waits for every replica still in sync to acknowledge —
`kgo.RequiredAcks(kgo.AllISRAcks())`, written down rather than inherited from the library's
default — and franz-go's idempotent writes stay on, which is what that ack level requires and
what deduplicates a retry inside one producer session (`docs/adr/fxts_common/0011`).

What that is worth is the operator's setting, not this module's. `acks=all` waits for every
replica *still in sync*, so a topic created with one replica has the leader as its entire
in-sync set and a lost leader loses a record a caller was told was accepted. Create the topics
with a replication factor — three is what `docs/fxts_gateway/DEPLOY.md` asks for.

`broker/pulsar` has no counterpart to ask for: `pulsar-client-go` exposes no durability field,
so persistence is the namespace's and the broker's setting. The Kafka promise is what the
services' deploy docs point here for rather than restate.

## Toolchain

The official Go 1.27.3 distribution includes the standard-library `uuid`
package (`go list uuid`). `uuid.UUID` is the shared ID type everywhere; no
custom toolchain, dependency alias or wrapper is needed. `pguuid` handles the
Postgres side.

## The gate

There is no CI file and no linter beyond what the standard tooling gives. Every
change to this module is checked with all of these, from the module root:

```bash
gofmt -l .                                   # must print nothing
go vet ./...
go vet -tags integration ./...
go test -race -count=2 ./...
INTEGRATION=1 go test -tags integration ./... # needs a real broker
```

Integration tests are build-tagged `integration` as well as gated on
`INTEGRATION`, so an ordinary `go test ./...` never reaches for a broker. They
default to the ports `fxts_trading`'s `compose.yaml` publishes, so a gated run
after `podman compose up` needs no environment.

`go mod tidy` needs the network. Offline, keep `go.mod`'s pins as they are and
add the `go.sum` entries they need.

## What is deliberately not here

- **Retry, backoff, and error classification.** A failed publish is reported and
  the decision is re-made on the service's next pass; a database error that is
  worth retrying is worth retrying with the service's own budget and jitter
  (`docs/adr/fxts_common/0008`).
- **Business rules.** The trading engine, the stop-out rule, the gateway's
  streams and account API, and the dead-letter queue all live above the seam.
- **Infrastructure files.** No `compose.yaml`, no `.env.example`, no scripts.
  Each service ships its own, because only the service knows its own ports,
  database, and topic-creation one-shot.
- **A status buffer, a metrics collector, or a config framework.** A knob with
  no observable difference is deleted rather than kept; an option nobody can
  reach is deleted too.
- **HTTP plumbing for a caller API.** No server shell, request-body decoder, or
  error envelope: the one service that serves a caller owns that edge, because
  the refusal codes and messages there are its contract. The operational port is
  the exception — `debug` serves it, and its answers are a family decision rather
  than a service's contract (`docs/adr/fxts_common/0006`, `docs/adr/fxts_common/0010`).

## Releasing

Tags are the only release mechanism, and they are pushed before anything depends
on them. A tag is never moved or reused; it is bumped whenever a migration needs
something the published tag does not carry, so the number says nothing about which
service it was for. A service pins the newest tag at the time it migrates —
three services on three different tags is normal, and none of them builds
against a moving commit. The tags in this repository are path-scoped
(`backend/fxts_common/v…`); each service's `go.mod` records its release pin.
The gitignored `go.work` stays: it is what makes an edit here visible to
all three services before it is tagged, and no service's build depends on it.

A migration that changes observable behavior on a published API is recorded as
an ADR in that service's own tree — `docs/adr/fxts_trading/`,
`docs/adr/fxts_risk/` or `docs/adr/fxts_gateway/` — not here.

A tag may also remove something. A package no service imports is deleted rather
than left published, so the tags after it no longer carry it and the tags before
it keep exactly what they had (`docs/adr/fxts_common/0010`).
