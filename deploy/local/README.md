# The local test stack

One trading service, one gateway, one nginx — every process a container, including the two
Go binaries. The browser gets `frontend/dist` at `http://localhost:8085/`, and
`http://localhost:8085/api/v1/*` reaches the gateway with that prefix stripped.

This directory exists because the stack spans three things that each own their own
configuration: `backend/fxts_trading` and `backend/fxts_gateway` keep their own
`compose.yaml` files and neither knows about the other, and the root deliberately holds no
compose file (README.md, "What the root deliberately does not hold"). Bringing them up
together, with a proxy in front, is a fourth thing — so it lives here. The one change
outside this directory is `cmd/loadgen`'s `-quotes-only` flag, which turns that generator
into a price feed with no accounts and no commands; nothing else in `backend/` was touched.

## Bring it up

```sh
cd deploy/local
./gen-env.sh                    # .env: the two signing keys and the admin password
./build.sh                      # the three images
podman compose --profile quotes up -d
```

`gen-env.sh` prints the credentials it generated. Log in at `http://localhost:8085/` with
that `ADMIN_USERNAME` / `ADMIN_PASSWORD`, and the `provision` one-shot has already attached
one trading account, so the account and order reads have something to show.

`--profile quotes` is what puts prices on `fx.quotes`, which is what lets an order open
(see "Orders need a price" below). Drop it and the stack is trading, gateway and nginx with
no market data. The flag belongs before the subcommand — this compose provider refuses
`up -d --profile quotes`.

`build.sh` rather than `--build` because a Go image built from an empty module cache fetches
this family's whole module graph — `pulsar-client-go` pulls in `k8s.io/*` and athenz — which
takes tens of minutes over a laptop's link. `build.sh` mounts the host's `go env GOMODCACHE`
into the build, and a compose `build:` step cannot mount anything. `podman compose up -d
--build` produces the same images, slowly.

To rebuild one thing after editing it, `./build.sh trading` or `./build.sh gateway`, then
`podman compose up -d`. After changing the frontend, run `./build.sh nginx` and
recreate nginx. Its build installs the locked frontend dependencies and compiles
the real Gateway client with `VITE_DEMO_MODE=false` and `VITE_GATEWAY_URL=/api/v1`.
It never needs a host `frontend/dist` or `.env`. A standalone `npm run build`
in a clean `frontend/` checkout still produces the demo.

Recreating the gateway changes its address, and nginx resolved `gateway` when it started, so
an `--force-recreate gateway` wants `--force-recreate nginx` in the same command or the
proxy answers 502 until it restarts.

## What is running

| Container | What it is | Host port |
| --- | --- | --- |
| `fxts-local-nginx` | `frontend/dist`, and `/api/v1/*` → the gateway | `127.0.0.1:8085` |
| `fxts-local-gateway` | `cmd/server` | `127.0.0.1:8094` → its `/healthz`, `/readyz`, `/metrics` |
| `fxts-local-trading` | `cmd/tradingd` | `127.0.0.1:8091` → its `/healthz`, `/readyz`, `/metrics` |
| `fxts-local-gateway-postgres` | the gateway's `fxts` database | `127.0.0.1:5442` |
| `fxts-local-trading-postgres` | trading's `fxts_trading` database | `127.0.0.1:5443` |
| `fxts-local-redpanda` | the broker | `127.0.0.1:29092` |
| `fxts-local-topics` | one-shot: the topics, at the contract's partition counts | — |
| `fxts-local-readonly-role` | one-shot: `scripts/readonly-role.sql`, the gateway's read-only role | — |
| `fxts-local-provision` | one-shot: `cmd/accountctl`, one account for the seeded admin | — |
| `fxts-local-quotes` | `cmd/loadgen -quotes-only`, the price feed — only with `--profile quotes` | — |

The ports are a different family from `5432`/`5433`/`9092` that the per-service stacks use,
so this stack and those can run at the same time. The gateway's API port is not published
at all: nginx is the only thing that reaches it, which is what
`docs/fxts_gateway/PRODUCTION.md` asks of a proxy (`docs/adr/fxts_gateway/0011` keeps
`/metrics` and `/debug/pprof/` off that port too, so scrape `8094` instead).

Containers talk to each other by service name, and the broker needs both of its listeners
to make that work: a container dials `redpanda:9093`, because `127.0.0.1` inside a
container is that container, while a host-side `rpk` dials `127.0.0.1:29092`.

## Checking it by hand

```sh
curl -s http://localhost:8085/ | head -3                     # the frontend shell
curl -s http://localhost:8094/readyz                         # the gateway, past its startup gate
token=$(curl -s -X POST http://localhost:8085/api/v1/auth/login \
  -H 'content-type: application/json' \
  -d '{"username":"demo","password":"'"$(grep '^ADMIN_PASSWORD=' .env | cut -d= -f2-)"'"}' \
  | sed -n 's/.*"access_token":"\([^"]*\)".*/\1/p')
curl -s http://localhost:8085/api/v1/accounts -H "Authorization: Bearer $token"
curl -s http://localhost:8085/api/v1/quotes -H "Authorization: Bearer $token"   # the prices the page polls
curl -s "http://localhost:8085/api/v1/orders?account_id=$(curl -s http://localhost:8085/api/v1/accounts -H "Authorization: Bearer $token" | sed -n 's/.*"account_id":"\([^"]*\)".*/\1/p')" \
  -H "Authorization: Bearer $token"
```

An unknown path under `/api/v1/` answers the gateway's own `404 route_not_found` rather
than nginx's 404 — the prefix is stripped before the request arrives, so the gateway sees
`/whatever` and answers it as its own route table does.

## Orders need a price, and only the `quotes` profile produces one

`fxts_risk` is not in this stack, and trading prices a BUY from the quote cache. With
nothing publishing `fx.quotes`, `POST /api/v1/orders` is answered `202 pending` and then
refused on `fx.trades` with `NO_QUOTE` — login, accounts and order reads all work, opening a
position does not.

The `quotes` profile is `cmd/loadgen -quotes-only` running from the trading image: one quote
batch every 200 ms for the eight currency pairs `cmd/loadgen` knows, EURUSD first, which is
the symbol the form defaults to. The batch interval is not `-rate`, so prices stay inside
trading's `QUOTE_MAX_AGE` of 1s. It seeds no accounts, publishes no commands and opens no
`fx.trades` subscription, so it adds no orders to the database and no consumer group to the
broker.

```sh
podman compose --profile quotes up -d     # prices on
podman compose stop quotes                # prices off
```

An order placed while the feed is running opens with an `open_price`, debits margin, and
closes with P&L. Stop the feed and the next order is `NO_QUOTE` again within a second.

## Look at the data

```sh
psql 'postgres://fxts:fxts@127.0.0.1:5443/fxts_trading' -c 'select * from orders limit 5'
psql 'postgres://fxts:fxts@127.0.0.1:5442/fxts'         -c 'select username, role from users'
rpk topic consume fx.trades --brokers 127.0.0.1:29092 -f '%s\n'   # Ctrl-C to stop
```

## Tear it down

```sh
podman compose down          # containers only; the databases keep their data
podman compose down -v       # and the two Postgres volumes
```

`down -v` is the reset: the next `up` applies both schemas again, re-seeds the admin, and
the `provision` one-shot creates a fresh account.
