# 8. Retry, backoff and error classification stay in the services

Status: accepted.

## Context

Each service already has a retry policy, and the policies are shaped by different
questions:

- **`fxts_trading`** retries a *flush*: an infrastructure error inside a batch's
  transaction is retried up to `RETRY_ATTEMPTS` (default 3) with jittered backoff
  before the commands in it are answered `FAILED` (`docs/adr/fxts_trading/0003`). The
  budget is per batch, because the batch is the unit of work and a rollback that
  succeeds on the third attempt answers every command in it `OK`.
- **`fxts_risk`** retries a *close*, keyed by `close_id`: `CLOSE_MAX_ATTEMPTS` (3)
  publishes for one position, and exhausting it makes the claim go cold for one more
  TTL window and then releases it, so a fresh `close_id` decides again
  (`docs/fxts_risk/ARCHITECTURE.md`). The budget is per decision, because a stop-out
  that keeps being refused is a disagreement about the book rather than a broker
  outage.
- **`fxts_gateway`** has none: it publishes once and answers `202`, and the executor
  decides.

A shared retry helper would have to pick a unit — attempt count, deadline, budget per
message — and none of those three is the same in the three services. Worse, it would
have to classify errors to decide what to retry, and the classification is local: a
unique-violation is a business conflict to trading and a redelivery to risk, while a
connection error is retryable in both for different reasons. Trading's taxonomy
(`internal/exec`) exists precisely because that judgement needs to know what the
transaction was doing.

The thing the module *does* need to say is what a failure means to the seam, and that
is already in the seam: `Producer` sends once and reports what the broker said
(`broker/broker.go`), and `Commit` is called only after the work finished
(`docs/adr/fxts_common/0002`). Those two rules are what make "retry by not acknowledging" work on
either transport.

## Decision

Nothing in this module retries business work, and nothing in it classifies errors:

- **`Producer.Produce` sends once.** A failed publish returns an error; the caller
  leaves offsets uncommitted (Kafka) or nacks (Pulsar) so the same decision is re-made
  from the same records. No internal retry means no half-sent burst — a message naming
  a topic the gate did not verify fails the whole burst before the broker is contacted.
- **There is no retry budget, no backoff helper, no `IsRetryable`, no
  `RETRY_*` environment name here.** A service's budget is its own (`RETRY_ATTEMPTS`,
  `CLOSE_MAX_ATTEMPTS`) and its own jitter, because a shared jitter is a shared
  thundering herd.
- **What the module keeps is transport-level pacing**, which is not a policy about
  work: franz-go's `RetryBackoffFn` configures the client's own request loop, and the
  Pulsar adapter pauses between failed receives so a down broker does not spin. Both
  are inside an adapter, neither changes what a Handler sees, and neither decides
  whether a message is tried again.
- **`wire.Code.Retriable()` is a statement about a refusal, not a policy.** It says
  whether replaying the same command *could* succeed (`QUOTE_STALE`, `NO_QUOTE`,
  `INTERNAL`, `STALE_COMMAND`, `FUTURE_TIMESTAMP`; the other eight cannot), which a
  reader needs to decide whether to hold a position or drop it
  (`docs/adr/fxts_common/0004`). What a service then does with a retriable code is its own:
  risk keeps the position and tries again on the next pass, trading answers the
  command and lets the sender replay.
- **Idempotency, not retry, is what makes redelivery safe**: the natural keys a
  command carries collide with what it already wrote rather than writing twice
  (`docs/adr/fxts_trading/0001`).

## Consequences

- A shared module cannot "make publishes reliable", and a service that wants that has
  to say so itself, with its own budget, in its own code. That is the correct place:
  the budget is a statement about the work, not about the transport.
- The failure modes stay legible. A publish failure means a redelivery is coming, so
  the observable symptom is consumer lag growing
  (`docs/adr/fxts_common/0002`) rather than a silent retry that eventually succeeds and hides the
  outage.
- Trading's and risk's retry code stays where it is and is not touched by the
  migration, so neither service's behavior changes because of this.
- Adding a retry to a shared helper later means adding a unit and a classifier, and
  the argument above says both would be wrong for at least one service — so the
  alternative is a per-service policy passed in, which is what the services already
  have.
- A code added to `wire` in a later version is permanent-by-default, which is the
  conservative direction for a reader that holds positions
  (`docs/adr/fxts_common/0004`); a service that wants the opposite reads `Retriable()` and says
  so locally.

## Amendment: Kafka transport redelivery

Leaving an individual Kafka offset uncommitted is not a negative
acknowledgement: the next poll advances and a higher commit covers everything
before it. Each partition worker therefore waits for the current poll's actual
commit (which may be deferred by a batcher). On a handling or commit error it
redelivers that same poll with a short delay; it does not classify the error
or choose a business retry budget. Revocation cancels the assignment and
invalidates old commit callbacks. Other partitions retain their own workers.
When a worker queue fills, pause fetching only that partition until it has
room. For a tail-starting group with no committed offset, store the first
record's own offset before delivery, not the offset after it. A restart can
then recover that first job without including historical records from before
the group started.
