# Codebase review: durable commands, consistent reads and the local stack

Scope: the four modules under `backend/`, the browser client and demo, and
`deploy/local`. This is a repair against existing contracts, not a redesign of
the trading model. The documented close price, leverage, quote age, public HTTP
and broker schemas, and the best-effort trading status notification policy stay
unchanged. The infrastructure repository is outside the review.

## Acceptance criteria

1. **Trading — amounts and replay.** A successful `UPDATE_BALANCE` delivery
   must not move money twice. Persist the command ID, its inputs and absolute
   result in the same transaction as the update. Batch and single-item paths
   must agree. A later *distinct* command with the same delta is not a replay;
   a reused ID with different inputs must not move money. Test duplicate and
   intervening movements, rollback, and concurrent duplicate delivery. Receipts
   start on upgrade: historical movements cannot be reconstructed from a balance.
   Use the stored precision when reserving margin; a flat close must release
   exactly what was deducted. Replayed creates and orders, including duplicates
   in one poll, must report the actual committed values rather than a new quote.
2. **Kafka — no cumulative offset may cross unresolved work.** Work queued by
   trading is not durable just because its handler has returned. A handler error
   must not be logged away and later hidden by a higher offset. Keep progress
   independent by partition, order successful commits, and release waits on
   cancellation/revocation. Preserve Pulsar's individual acknowledgments and
   the services' existing business retry policies. Test a delayed commit followed
   by an immediate job, handler failure, and shutdown. Even if a partition stays
   blocked until its queue fills, other partitions must still receive new polls.
   Before handling the first delivered poll of a tail-starting group/partition,
   persist its starting offset: a restart while that poll is outstanding must not
   skip it by resetting to the new tail.
3. **Risk — one coherent book.** Read accounts and positions at the same
   PostgreSQL snapshot. Do not let overlapping reconciles install in completion
   order, or replace account events the owner applied during a read. A failed
   publish followed by redelivery must re-evaluate the affected account without
   applying a movement twice. A queued quote must not hang shutdown, and the
   metrics goroutine must not read owner-only maps. Test with controlled
   snapshots, delivery failures and cancellation, not wall-clock sleeps.
   A successful movement re-emitted with a later notification timestamp is
   still the same command; it must not undo a subsequent successful movement.
   This also applies to old, previously unseen events delivered after startup:
   treat unversioned successes as invalidations and refresh the named accounts
   from trading before deciding. See the [replay fence](risk-replay-fence.md)
   for the scoped-read, cancellation and availability criteria.
4. **Gateway — consistent state.** Password change and refresh revocation must
   commit together; disjoint profile edits must not undo each other. Account
   summaries must present balance and margin from the same snapshot. Track each
   trade socket once for lifecycle events, including sockets with no bindings;
   the quote snapshot must precede queued live frames. Debug logging must not
   reveal credentials or consume an unbounded body. Exercise these boundaries
   using local fakes or isolated test databases.
5. **Frontend and local builds.** The nginx image must build the real Gateway
   client at `/api/v1` from a clean checkout, independently of ignored env files
   or host build output; a normal frontend build remains a demo. Validate the
   generated client, not just the existence of `dist`. Demo accounting must
   agree with the documented trading price and cannot spend collateral reserved
   by another accepted order. Display large Gateway amounts from the decimal
   string, without losing dollars or cents to a floating-point conversion.
   Use locked dependencies. Local Go image builds
   must have an explicit path to the repository's required toolchain and use the
   reviewed common implementation, without replacing the modules' release pins.
   The local provision one-shot must be safe to re-run: on the same user's
   existing alias, reuse its binding and never re-seed a funded account. If
   binding succeeded but publish did not, an explicit bootstrap/recovery mode
   republishes the same account ID with the operator's requested seed. Ordinary
   provisioning must still reject an alias collision. Test repeat, failed
   publish then retry, and isolation between users.

## Release boundaries

- Make only additive database changes and keep all trading writes in trading.
  Drain/pause old writers and establish a committed offset boundary before
  enabling receipt-based redelivery; do not replay pre-upgrade deltas as if
  they had receipts. Test with fresh/disposable databases, never operator data.
- Publish a new path-scoped common tag and update service pins as a separate
  release; do not move an existing tag. Verify the working tree as a multi-module
  workspace as well as the independently pinned service builds.
- A snapshot being internally consistent does **not** identify which queued
  trade events are already represented in it. Do not apply unversioned event
  deltas to the snapshot. Confirm the affected account set against trading's
  primary; an older event then cannot undo a newer committed balance. An
  optional revision protocol could remove some reads in a future deployment.

## What to verify before release

- From each Go module, run `go test -race -count=1 ./...` and `go vet ./...`.
  In common and risk also compile/vet with `-tags integration`. Repeat against
  an external `GOWORK` using all four local modules, not only the published pin.
- Use an isolated PostgreSQL 17 database and the actual read-only roles for the
  repository integration suites. The trading tests write; never point them at
  an operator's book. The Kafka tests need their own group/topic fixtures.
- In `frontend/`, run `npm ci`, `npm test`, and `npm run build`. A clean build
  should show the demo. In the nginx build, submitting the login form must
  instead send an HTTP POST to `/api/v1/auth/login`.
- On a disposable stack, run provisioning twice and verify there is still one
  funded account. Send a fresh quote, open, verify balance less margin equals
  quota, then close and verify the final balance and zero locked margin.

## Verification record (2026-12-07)

- Go: race tests and vet across all four local modules; independently pinned
  service builds also tested. PostgreSQL 17 fixtures covered duplicate balance
  movements, rollback, concurrent orders, coherent reads and read-only roles.
- Deterministic tests covered handler/commit failures and deferred Kafka
  acknowledgements. Real Kafka tests covered saturated partitions and restart
  of a new tail-starting group. A real risk daemon on
  the original code published an erroneous close on a retained withdrawal;
  the repaired daemon acknowledged that record without a close, then published
  exactly one for a new committed breach. A real hot standby was also rejected;
  both read paths worked after promotion to primary.
- Cross-service: repeated provisioning created one funded binding, then HTTP
  login, quotes, open, close, final balances/margin and logout passed. Separately,
  risk's close reached trading and the expected closed order and balance were
  observed in PostgreSQL.
- Frontend: 21 tests passed; the compiled default bundle performed a demo login
  without a network call, and the compiled nginx bundle posted to
  `/api/v1/auth/login`. Compose configuration validated and all four local
  Linux binaries built against the reviewed common module.
- **Not run:** a real Pulsar broker or a full Docker Compose container startup.
  No module tags published and no production deployment performed. The cutover
  for new balance receipts is described in [trading deploy](../fxts_trading/DEPLOY.md).
