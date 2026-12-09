# B03 application profile

No experiment settings are read unless `FXTS_EXPERIMENT_PROFILE` is set.
Use a clean isolated stack/database and new `RUN_ID` for each run; cursor isolation is not data isolation.
Do not run production data through the synthetic fixture.

* `SYSTEM` and `MQ_KIND` must both name the runner's selected `kafka` or `pulsar`. Remove legacy `BROKER_TYPE` (a contradictory value is an error).
* Use `A1` or `A2` with `FXTS_TRADING_INSTANCES=6`; the runner starts the actual processes. Kafka uses consumer groups (unset `FXTS_ORDER_SUBSCRIPTION`); Pulsar defaults to `Failover` and permits only that explicit spelling. Optional `A2b` requires Pulsar, 12 Trading instances and explicit `Key_Shared`.
* `RUN_ID` and effective `INSTANCE_ID` must be 1–64 ASCII letters/digits/underscores/hyphens. Give each replica a distinct instance ID. Group names are `b03-{profile}.{run}.{service}.{role}`, with `.{instance}` for quote broadcast, gateway streams and the loadgen observer. Do not set `GROUP_*` overrides.
* `FXTS_ACCOUNT_MAP` names an explicit CSV, with header `logical_id,account_uuid,partition`, unique integers in 1–25000 and canonical lower-case UUIDv7s, and partition exactly `logical_id % 6`. All six partitions must be represented. The fixture in `fixtures/` contains only invented smoke accounts. Register additional experiment UUIDs explicitly; there is no hashing fallback or conversion of the wire UUID.
* Existing `TOPIC_*` settings still name the topics. Pre-create orders/accounts/trades with six partitions, quotes and the three Trading DLQs with one partition (including on Pulsar). The startup gate reads metadata; it does not provision topics. Unknown UUIDs on keyed topics reject the entire producer call before sending anything. Payloads, headers and key stay unchanged.
* With the broker endpoint environment set, `loadgen -check-profile -accounts 6` validates profile and mapping without contacting a broker or database. It does **not** certify topic existence, active consumers or delivery. A measured `loadgen -accounts N` seeds/uses the first N mapped UUIDs in CSV order. To publish only prices, use `-quotes-only`. The gateway's `accountctl` mints new UUIDs and is deliberately unavailable in profile mode.

## Building the experimental branch

In this unreleased branch the service modules temporarily replace their pinned common dependency with the adjacent checkout. Build from the complete monorepo (patched Go 1.27.3); record the **source commit**, not the old module tag. Before a service release, publish/review the new common module through the normal release process and replace each temporary sibling directive with that tag. Do not repoint the normal deployment or publish a release based on smoke results.
