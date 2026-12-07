# Follow-up spec: identify trade events already included in a risk snapshot

**Decision: implement a fence with the existing read contract now.** Trading
commits before publishing a success. Treat an unversioned success as a signal
to read the affected accounts from trading, **not** as a delta to apply to a
snapshot. It is not safe to infer ordering from an envelope timestamp, broker
publication time, or process-local memory.

## Failure and invariant

Suppose trading has committed a withdrawal and then a deposit. Risk starts
from a snapshot **after** the deposit; a retained notification for the earlier
withdrawal is delivered **after** startup. Its command ID is new to this
process. Its absolute post-balance can replace the current one and cause a
false liquidation. A close delta already included in a snapshot, a deleted
account, and several changes committed in one trading batch need the same
ordering guarantee.

An event may change the risk book only if it advances the authoritative state
known for that account. Missing history must trigger a consistent read, not a
decision from a partly applied transaction.

## Implementation and acceptance for the existing contract

- For one or more delivered trade jobs, collect distinct affected account IDs.
  Fetch just their balances and open orders in one read-only repeatable-read
  transaction against trading's primary. Absence in this read removes a stale
  account/order. A duplicate causes another authoritative read, not a second
  mutation. A refused close may still update this process's own pending claim.
- Keep database I/O off the quote/decision owner. Hold decisions for affected
  accounts while the read is pending or failed; unrelated accounts still
  take prices. Bound the pending work, coalesce IDs, and fence overlapping
  full and partial reads so an older result cannot overwrite a newer one.
  Do not issue queries per quote. A failed read or failed close publish must
  not acknowledge the trade job. Preserve pending close IDs across retries.
- Reproduce the withdrawal/deposit/restart example against today's wire format.
  Also verify a genuinely newer breach, a stale open after a close/delete,
  duplicated parts of a batch, failures/retries, and another account taking a
  price while a read is paused. Exercise the filtered SQL with the read-only role.
- The cost is one scoped read per group of trade notifications; it avoids a
  new required field or a mixed-writer deployment barrier for this fix. A
  PostgreSQL standby that can lag a published transaction must be rejected
  for both scoped and whole-book reads, even if its role can read both views.

## Optional future protocol (not required for the fence above)

1. Trading assigns a monotonic revision while it holds the account row lock,
   atomically with the changes. A replay returns the revision of the original
   change, not the current row revision. Account deletion retains a tombstone.
2. Expose the revision in trading's read-only projections and in the new event
   contract. A batch affecting several positions in one account needs either
   one complete account change-set per revision or an explicit part count and
   part identity. Risk must not mark a revision complete after just one part.
3. The repeatable-read snapshot installs state and revision together, including
   tombstones. Drop events already represented in the book. Apply complete
   consecutive changes once; on a gap, incomplete set, or missing revision,
   hold force-close decisions for that account and reconcile. A successful
   reconciliation releases the hold for that account, not for the entire book.
4. Roll out the additive schema and versioned producers first. Avoid a mixture
   of old writers silently making unversioned changes. Enable the consumer's
   revision checks only once its bootstrap data and producers are compatible.
   Keep old readers compatible during rollout; downgrade must not resume
   unguarded liquidation against a mixed stream.

## Acceptance for the optional revision protocol

- Start from the post-deposit snapshot, replay the withdrawal, verify **no
  FORCE_CLOSE**; a genuinely newer withdrawal still triggers the expected close.
- Re-emit a receipt with a fresh event timestamp, deliver a duplicate part, and
  deliver the second part of a multi-position close first. No balance or order
  moves twice; no decision is made on an incomplete revision.
- Deliver an old creation or opening after a delete snapshot; the account/order
  stays absent. Simulate a lost best-effort notification; the next revision
  gap reconciles before any decision and healthy unrelated accounts keep moving.
- Exercise both Kafka and Pulsar, including a restart, rebalance and mixed-version
  rollback. Broker offsets across topics are not a common clock.
