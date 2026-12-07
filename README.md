# fxts

A margin-trading simulator: four independently built Go modules in `backend/`,
a browser client and offline demo in [frontend/](frontend/README.md), and a
[local container stack](deploy/local/README.md). The root is not a Go module.

## The four modules

| Directory | What it is | Its own README |
| --- | --- | --- |
| `backend/fxts_common` | the library: the wire contract (`wire`), the broker seam and its Kafka and Pulsar adapters (`broker`), exact decimal money, the logger, the environment reader, the operational port | `backend/fxts_common/README.md` |
| `backend/fxts_trading` | the executor. Consumes commands, applies them to its own Postgres, publishes one status event per command. `cmd/tradingd`, plus `cmd/loadgen` to drive it | `backend/fxts_trading/README.md` |
| `backend/fxts_risk` | the liquidation engine. Prices every open position from `fx.quotes` in memory and publishes `FORCE_CLOSE`; writes nobody's database. `cmd/riskd` | `backend/fxts_risk/README.md` |
| `backend/fxts_gateway` | the HTTP edge a user talks to: accounts, orders, two websockets. Publishes commands and reads trading's database through views, as a role that can write nothing. `cmd/server`, plus `cmd/accountctl` to provision accounts | `backend/fxts_gateway/README.md` |

`fxts_common` is a library and not a framework. No `main()` of a service lives in it, no
package under `internal/` lives in it, and nothing in it decides what money is or what a
command means — a package no service imports gets deleted rather than kept
(`docs/adr/fxts_common/0010`).

## How they meet

Only `fxts_trading` writes trading's database. The gateway publishes a command and answers
`202` from the publish (`docs/adr/fxts_gateway/0003`); trading decides whether it happened
and publishes the answer on `fx.trades`; the gateway's streams and the risk engine consume
that answer. The gateway and the risk engine read trading's state through three views under
read-only roles (`docs/adr/fxts_trading/0012`, `docs/adr/fxts_trading/0013`), so a
liquidation is decided from the book and never waits on a row it has no business reading
(`docs/adr/fxts_risk/0002`).

| Topic | Partitions | Key | Produces | Consumes |
| --- | --- | --- | --- | --- |
| `fx.orders` | 6 | `account_id` | gateway, risk engine | trading |
| `fx.accounts` | 6 | `account_id` | gateway's `cmd/accountctl` | trading |
| `fx.quotes` | 1 | `symbol` | market data — `cmd/loadgen` on a laptop | trading, risk, gateway |
| `fx.trades` | 6 | `account_id` | trading | risk, gateway |
| `<topic>.dlq` | 1 | as received | trading | operators |

Delivery is at-least-once in both directions, and the caller-supplied UUIDv7 ids are the
primary keys. Orders, closes and accounts have natural IDs; a balance delta has
no natural row, so trading also records its `command_id` in an immutable movement
receipt (`docs/fxts_trading/DATABASE.md`). Money
is a decimal string with exactly `wire.Scale` (10) decimals on the wire and `numeric(38,10)`
in Postgres, never a float (`docs/adr/fxts_common/0005`). The message shapes are defined
once, in `backend/fxts_common/wire`, and written out in `docs/fxts_common/MESSAGES.md`.

## Reading order

`GLOSSARY.md` first: it is the single glossary for all four modules, and it also states the
three path conventions every document here uses. Then `docs/fxts_common/MESSAGES.md`, which
is the contract rather than a description of it. Then a service's documents in
`docs/<service>/`, which is where the depth lives: the README in `backend/<service>/` says
what the service is and how to run it and stops there.

`docs/adr/<service>/` holds the decision records, numbered per service and named by their
number. They are records, not a specification: the wording at the time of the decision
stays, and a change to a current-state fact is added as an Amendment rather than written
over the Context that explains it.

## Getting a stack up

From the repository root. Rootless podman is what these files are written for; `docker
compose` reads the same files.

```bash
cd backend/fxts_trading
podman compose --profile kafka up -d   # Postgres on 5433, Redpanda on 9092, topics created
cp .env.example .env                   # .env is git-ignored; it holds the values with no default
set -a; . ./.env; set +a               # podman reads .env itself; the Go process does not
go run ./cmd/tradingd                  # applies the schema, including the gateway_* views
cd ../..                               # stop tradingd once the views exist
psql 'postgres://fxts:fxts@127.0.0.1:5433/fxts_trading' \
  -f backend/fxts_trading/scripts/readonly-role.sql   # the gateway's and risk's read-only roles
```

Then either edge, in any order:

```bash
cd backend/fxts_gateway
podman compose up -d                   # the gateway's own Postgres, on 5432, database fxts
cp .env.example .env                   # then set JWT_KEY and JWT_REFRESH_KEY, 64 hex each
set -a; . ./.env; set +a
go run ./cmd/server

cd ../fxts_risk
cp .env.example .env                   # its TRADING_DATABASE_URL is the fxts_risk role from above
set -a; . ./.env; set +a
go run ./cmd/riskd                     # no compose file of its own: it reads trading's stack
```

Nothing is decided until an account exists: `riskd` starts against an empty book, warns that
`gateway_accounts` has no rows, and watches nothing until `cmd/accountctl` provisions one
(`docs/adr/fxts_gateway/0001`, `docs/adr/fxts_risk/0011`).

`MQ_KIND` chooses Kafka or Pulsar in all three services, one broker at a time, and it is
read at startup rather than compiled in (`docs/adr/fxts_common/0002`). Nothing is guessed:
`MQ_KIND`, the endpoints it names and each service's database URL have no defaults, and a
service exits with an operator-facing message rather than starting against a half-configured
environment (`docs/adr/fxts_common/0003`, `docs/adr/fxts_risk/0005`). The gateway likewise
refuses to start without `JWT_KEY` and `JWT_REFRESH_KEY`, 64 hex characters each — a
committed default would let anyone mint an access token (`docs/fxts_gateway/DEPLOY.md`). The
startup gate also refuses a topic it cannot confirm exists.

Everything above runs the Go binaries on the host. `deploy/local` is the alternative for a
stack that is entirely containers, the two Go services built into images included: trading,
the gateway, and one nginx that serves `frontend/dist` and forwards `/api/v1/*` to the
gateway with that prefix stripped. It publishes its own port family — `8085` for the browser,
`5442` and `5443` for the two databases, `29092` for the broker — so it can run beside the
stacks above, and `deploy/local/README.md` is the list of what it brings up. Its `quotes`
profile is what puts prices on `fx.quotes`; with no feed every order is refused `NO_QUOTE`,
because trading prices an order from the quote cache.

Ports are a family decision, not per-process, because all four things run on one laptop:

| Port | What is on it |
| --- | --- |
| 5432 | the gateway's Postgres, database `fxts` |
| 5433 | trading's Postgres, database `fxts_trading` |
| 9092 | Redpanda, under `--profile kafka` |
| 6650, 8082 | Pulsar's broker and admin API, under `--profile pulsar` |
| 8080 | the gateway's API for callers |
| 8081, 8083, 8084 | trading's, risk's and the gateway's operational ports: `/healthz` for liveness, `/readyz` for readiness, `/metrics`, `/debug/pprof/` (`docs/adr/fxts_common/0006`) |

8082 belongs to Pulsar's admin API rather than to a service: `riskd` has to dial that
endpoint to ask whether its topics exist, and a port a process dials cannot also be the port
it listens on (`backend/fxts_risk/internal/config/config.go`).

## Building and testing

Every module is checked the same way, from its own directory:

```bash
gofmt -l .                                   # must print nothing
go vet ./...                                 # add `-tags integration` in fxts_common and fxts_risk
go test ./...
INTEGRATION=1 go test ./...                  # the stack: real Postgres, a broker where the test uses one
```

There is no CI file and no linter beyond the standard tooling, and nothing reaches for
infrastructure until `INTEGRATION=1` says to. `fxts_common/itest` is the one question every
such test asks, and its endpoints default to the ports `backend/fxts_trading/compose.yaml`
publishes, so a gated run in `fxts_common` or `fxts_risk` after `podman compose up` needs no
environment (`docs/adr/fxts_gateway/0014`). Those two modules additionally build-tag their
integration tests `integration`, so `-tags integration` belongs on both `go vet` and `go test`
there; in `fxts_gateway` and `fxts_trading` the file name and the skip are the gate, and the
tag selects nothing. The gateway's `internal/repo` tests take their endpoints from the
environment instead of a default: three DSNs, because seeding a row has to come from
trading's owner credentials while the read goes through the read-only role.

Use Go 1.27.3 as pinned in each module. Its official distribution includes the
standard-library `uuid` package: `go list uuid` should print `uuid`. No custom
toolchain or third-party UUID replacement is needed.

## Modules and tags

The library's module path is `github.com/kurotail/fxts/backend/fxts_common` — the path says
the directory it lives in, and it stays public, so no `GOPRIVATE` and no `insteadOf` rule is
needed to build any of this. The three services are modules named after their directories,
so an import inside one of them is `fxts_gateway/internal/handler` rather than a URL.

The library is released by path-scoped tags (`backend/fxts_common/v…`), each service pins one
tag in its `go.mod`, and a tag is never moved or reused: a tag is a release of what the
module was at that commit (`docs/adr/fxts_common/0001`). `go.work` and `go.work.sum` are
untracked on purpose — they exist so a local build can see the library before a tag carries
it, and nothing a service builds may depend on them.

To test edits to the common module together with all three services before release,
run this once from a checkout **without** a local workspace file:

```sh
go work init ./backend/fxts_common ./backend/fxts_trading ./backend/fxts_gateway ./backend/fxts_risk
```

Then run tests from each module as above. If a workspace already exists, add
missing modules with `go work use` instead. `GOWORK=off` tests the published
dependency pins; those builds pick up common fixes only after a new tag and
service pin updates. See the [review results and upgrade boundary](docs/review/2026-12-07-correctness.md).

## What the root deliberately does not hold

- **No root `go.mod`.** The four modules resolve independently, and one directory builds
  without the others.
- **No `docs/` inside a package.** One root tree, one directory per service, because the drift
  this family keeps fighting is a document saying one thing in one package and another in
  the next.
- **No root `.env`, compose file, or scripts.** Only a service knows its own ports, database,
  and topic-creation one-shot, so each ships its own (`backend/fxts_common/README.md`).
- **No secret at the root, or anywhere tracked.** `.env` is ignored in every package;
  `.env.example` is the template, and the values that decide security have no defaults.
