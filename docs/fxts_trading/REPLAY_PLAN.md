# Replayable trading input (B04, offline)

`loadgen replay-plan` generates **intents, not orders**. It does not connect to Kafka,
Pulsar, Postgres or Market. The default LoadGen still creates smoke accounts and prices;
`-quotes-only` still runs the price feed. Neither is a B04 workload, even under a
B03 A1/A2 transport profile. There is no live B04 switch pending the FIFO, no-position
and Notification contracts.

From `backend/fxts_trading`, using the module's pinned Go toolchain:

```sh
go build -o /tmp/loadgen ./cmd/loadgen
fixture=cmd/loadgen/testdata/replay
/tmp/loadgen replay-plan -manifest "$fixture/a1.json"
/tmp/loadgen replay-plan -manifest "$fixture/a2.json" -limit 1000 -intents > intents.jsonl
sha256sum intents.jsonl
cat "$fixture/first-1000.sha256"
```

The default output is one JSON summary. With `-intents`, stdout contains only the
canonical UTF-8 JSONL (including the final LF); the summary goes to stderr. The
digest covers exactly the emitted prefix. A full schedule, a prefix and a set of
acknowledged orders are three different counts. Never use this output as
`counts.json`, a Notification trace, or a measurement start marker.

### What pins a plan

- The `b04-plan-v1` manifest names the seed export and replay version, and pins both
  files by SHA-256 of their exact bytes. Relative paths resolve next to the manifest.
  A matching hash checks the supplied file, **not** the version restored in Postgres,
  the replay's cadence, or which file Market actually played.
- The account file is an ordered, **normal-only** export in the
  [B03 CSV format](../../backend/fxts_common/experiment/README.md), not the complete
  routing map used by Risk. Duplicate IDs/UUIDs, KRM logical IDs or bad partitions
  are refused before output. `scope: full-seed` requires 5,000 accounts; `fixture`
  allows the six invented B03 accounts. Only the export, never a UUID suffix, states
  the logical ID. Pin the ordered normal-order pair list in the same manifest.
- V1 uses Go PCG with seeds `(rng_seed, 0)`. Each slot draws account, pair, side,
  then open/close. The first three are uniform; the last is a 70:30 probability, not
  a quota. Size is 1,000. A close is for the account/pair; the sampled side does not
  select its FIFO position. No assumed fills, broker IDs, wall clock or run name enter
  the digest. Compare both the input manifest and the digest between brokers.
- The [A1](../../backend/fxts_trading/cmd/loadgen/testdata/replay/a1.json) and
  [A2](../../backend/fxts_trading/cmd/loadgen/testdata/replay/a2.json) fixtures use
  a five-row synthetic clock sample, **not E's replay**. Their rates are examples.
  At seed 42 the first 1,000 A2 intents include 690 opens and 310 closes; the first
  is a close, even with an empty book. No rejection or fill is invented.

### Time is relative to Market's replay zero

| Profile | Planned window | Where warm-up fits |
|---|---|---|
| A1 | `[0, 240 s)` at one of 20%, 50%, 80% of the supplied DB-only ceiling. Fractional rates are not rounded. | An explicitly requested warm-up occupies the leading seconds and generates ordinary slots labelled `warmup`; the remainder is labelled `measure`. |
| A2 | All of `[600, 1200 s)` at the supplied A2 rate. The gap at 900 s is 300 s into measurement. | Optional warm-up slots precede 600 s and never shorten the 600 measured seconds. |

`warmup_seconds` and `drain_seconds` default to zero in an offline plan. The exclusive
drain cutoff is reported separately; there are no planned sends in drain. For the
A1 fixture, 200/s produces 6,000 warm-up and 42,000 measured slots. The A2 fixture
has 1,200 measured slots and a 4-second drain. None of these counts is an achieved rate.
For real measurements C and E must supply a common start, record actual send seconds
and select a drain policy, not substitute the runner's default 120-second window.
