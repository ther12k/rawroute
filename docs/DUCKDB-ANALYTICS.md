# DuckDB analytics plan

Status: plan + exporter prototype. DuckDB is **optional** and never in the
request or settlement path (aligned with the Sol benchmark spec in
rawroute-rs `docs/BENCHMARK.md`: DuckDB-induced p99 degradation <= 10%,
workload W09 interference D0-D4, W08 SQLite ledger WAL batch/flush).

## Problem

RawRoute full overhead measured +3.1ms c1 / ~200rps ceiling (Oracle arm64
mock, 2026-12-27): per-request auth/budget/usage/logging on one process +
serialized SQLite queue. Analytics/dashboard scans on the same SQLite store
compete with that writer queue. DuckDB removes read analytics from the OLTP
store; it does not make per-request writes faster.

## Architecture

- **SQLite remains OLTP source of truth**: `rawroute_documents` (usage event
  documents), `usage_buckets` projection, budgets, keys. Settlement and
  budget reservation stay exactly as today.
- **Async batched export** (prototype: `scripts/analytics/export-usage.ts`):
  short read-only batches from `usage_buckets` -> NDJSON partitions per day
  (`usage_buckets-YYYY-MM-DD.ndjson` + sha256 + watermark), atomic rename.
  Later: Parquet via DuckDB `COPY ... TO ... (FORMAT PARQUET)` once the
  DuckDB binary/extension is approved as a dependency; NDJSON is readable by
  DuckDB `read_json()` today with zero new dependencies.
- **DuckDB side**: attach partitions as views; dashboard/report queries
  (cost by model/key/day, success rate, latency percentiles from event
  export) run against DuckDB, not the gateway process. Retention: keep
  hourly buckets 90d in SQLite, daily partitions indefinitely in object
  storage; prune SQLite only after partition checksum verified.
- **Backfill**: `--since <iso>` re-export; partitions are rewritten per day
  slice, idempotent. Event-level backfill from `rawroute_documents` follows
  the same watermark pattern on `updated_at`.
- **No per-request DuckDB writes, no DuckDB in settlement.** Exporter runs
  cron/systemd-timer (5-15 min) or manually; failure only delays analytics.

## Interference budget (W09 D0-D4)

| Level | Load | Gate |
|---|---|---|
| D0 | DuckDB/exporter off | baseline p99 |
| D1 | exporter idle-box | p99 degradation <= 10% |
| D2 | exporter during gateway load | p99 degradation <= 10% |
| D3 | dashboard DuckDB query during load | p99 degradation <= 10% |
| D4 | backfill during load | p99 degradation <= 10%, else backfill is off-peak only |

Exporter mitigations: read-only connection, short batches, `nice`/CPU cap,
export on a replica/snapshot file if D2 fails on the gateway box.

## Expected gain

- Dashboard/report scans leave the serialized SQLite queue: protects the
  ~200rps ceiling and c50 tail under analytics load; no change to c1
  overhead by itself.
- Combined with in-memory auth/budget cache + batched ledger flush (W08:
  WAL, batch 32/128, flush 5/20/100ms), target overhead +3.1ms -> <=1ms.
  DuckDB is the read-side half; write-side batching is a separate slice.

## Open decisions (Rizky)

1. DuckDB as embedded dependency vs external binary/cron only (recommend
   external first: zero gateway footprint).
2. Partition storage: local disk vs S3/gateway-storage.
3. Event-level export (raw usage events) vs buckets-only v1 (recommend
   buckets-only; events only if percentile reporting needs them).

## Write-side group-commit + exporter watermark (slice, Astra 88 HOLD follow-up)

- Usage events now group-commit: concurrent `recordUsageEvent` calls share
  one SQLite transaction/fsync via a bounded micro-batch queue (batch 64,
  queue 1024 with backpressure, 2ms flush delay; env-tunable
  `RAWROUTE_USAGE_WRITE_*`). Each caller still awaits its own commit, so
  billing durability is unchanged; duplicate ids resolve not-inserted
  without failing the batch.
- Fixture bench (`scripts/analytics/bench-write-coalescing.ts`, Bun 1.5
  laptop, synchronous=FULL): per-request tx 1,709 writes/s, p99/write
  2.377ms -> group-commit-64 64,474 writes/s, p99/write 0.019ms.
  Exporter fixture: 720 bucket rows / 30 partitions in 90.9ms; group-commit
  batch p99 1.737ms idle vs 1.458ms after export. Fixture only — full
  gateway D2 p99 under load is still owed before claiming the <=10% gate.
- Exporter watermark is crash-safe: whole-day partitions re-exported for
  watermark day minus overlap (default 2 days) so mutable bucket upserts
  are corrected; partition+sha256 fsync+rename, re-read validation, then
  watermark commits last atomically. Crash before watermark = replay
  converges byte-identical. Corrections older than the overlap window
  need explicit `--since` backfill.
