#!/usr/bin/env bun
/**
 * Batched usage export for DuckDB analytics (docs/DUCKDB-ANALYTICS.md).
 * Reads usage_buckets from the SQLite OLTP store in short read-only batches
 * and writes NDJSON day partitions DuckDB can query with read_json().
 * Never in the request/settlement path; run from cron/systemd or manually.
 *
 * Crash-safety / idempotency (Astra P2):
 * - usage_buckets rows are mutable upserts, so each run re-exports whole day
 *   partitions for every day >= (watermark day - overlapDays). A bucket
 *   updated after its first export is therefore corrected on the next run,
 *   as long as the update lands inside the overlap window (default 2 days;
 *   older corrections need an explicit --since backfill).
 * - Partition write order: tmp file -> fsync -> rename -> fsync dir, then
 *   the .sha256 sidecar the same way. The partition is re-read and its
 *   sha256 + row count validated before the watermark may advance.
 * - Watermark commits last, atomically (tmp -> fsync -> rename -> fsync dir),
 *   only after every partition is durable and validated. A crash anywhere
 *   before that leaves the old watermark; replaying re-exports the same
 *   deterministic day slices and converges to identical files.
 *
 * Usage: bun scripts/analytics/export-usage.ts --sqlite <db> --out <dir>
 *        [--since <iso>] [--overlap-days <n>]
 */
import { Database } from "bun:sqlite"
import { createHash } from "node:crypto"
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, writeFileSync } from "node:fs"
import { join } from "node:path"

export type ExportResult = { rows: number; partitions: string[]; exportedThrough: string | null }

function fsyncDir(dir: string) {
  const fd = openSync(dir, "r")
  try { fsyncSync(fd) } finally { closeSync(fd) }
}

function writeDurableAtomic(dir: string, name: string, body: string) {
  const tmp = join(dir, `.${name}.tmp`)
  const fd = openSync(tmp, "w")
  try {
    writeFileSync(fd, body)
    fsyncSync(fd)
  } finally { closeSync(fd) }
  renameSync(tmp, join(dir, name))
  fsyncDir(dir)
}

function dayOf(iso: string) { return iso.slice(0, 10) }

function shiftDay(day: string, deltaDays: number) {
  const date = new Date(`${day}T00:00:00.000Z`)
  date.setUTCDate(date.getUTCDate() + deltaDays)
  return date.toISOString().slice(0, 10)
}

export function exportUsageBuckets(
  sqlitePath: string,
  outDir: string,
  since?: string,
  overlapDays = 2,
): ExportResult {
  const db = new Database(sqlitePath, { readonly: true })
  try {
    mkdirSync(outDir, { recursive: true })
    const watermarkPath = join(outDir, "watermark.json")
    const watermark = existsSync(watermarkPath)
      ? JSON.parse(readFileSync(watermarkPath, "utf8")).exportedThrough as string | null
      : null
    // Whole-day slices from the overlap window start; --since is an explicit
    // backfill floor and also re-exports whole days from that day.
    const floorDay = since
      ? dayOf(since)
      : watermark
        ? shiftDay(dayOf(watermark), -Math.max(0, overlapDays))
        : null
    // Stream rows (iterate, push) — .all() + spread-copy per row was O(n^2).
    const partitions: string[] = []
    let rowCount = 0
    let lastBucketStart: string | null = null
    let day: string | null = null
    let dayRows: Record<string, unknown>[] = []
    const flushDay = () => {
      if (!day || !dayRows.length) return
      const name = `usage_buckets-${day}.ndjson`
      const body = dayRows.map((row) => JSON.stringify(row)).join("\n") + "\n"
      const digest = createHash("sha256").update(body).digest("hex")
      writeDurableAtomic(outDir, name, body)
      writeDurableAtomic(outDir, `${name}.sha256`, digest + "\n")
      const landed = readFileSync(join(outDir, name), "utf8")
      const landedDigest = createHash("sha256").update(landed).digest("hex")
      const landedRows = landed.trim() ? landed.trim().split("\n").length : 0
      if (landedDigest !== digest || landedRows !== dayRows.length) {
        throw new Error(`Export validation failed for ${name}: sha256/row-count mismatch, watermark not advanced.`)
      }
      partitions.push(name)
      dayRows = []
    }
    const query = db.query(
      `SELECT * FROM usage_buckets ${floorDay ? "WHERE bucketStart >= ?" : ""}
       ORDER BY bucketStart, workspaceId, granularity, gatewayKeyId, gatewayModelId`,
    )
    for (const row of query.iterate(...(floorDay ? [`${floorDay}T00:00:00.000Z`] : [])) as Iterable<Record<string, unknown>>) {
      const rowDay = dayOf(String(row.bucketStart))
      if (day !== null && rowDay !== day) flushDay()
      day = rowDay
      dayRows.push(row)
      rowCount++
      lastBucketStart = String(row.bucketStart)
    }
    flushDay()
    const exportedThrough = rowCount ? lastBucketStart : watermark
    // Watermark last: only durable+validated partitions are covered by it.
    writeDurableAtomic(outDir, "watermark.json", JSON.stringify({
      exportedThrough,
      rows: rowCount,
      overlapDays,
      at: new Date().toISOString(),
    }) + "\n")
    return { rows: rowCount, partitions, exportedThrough }
  } finally {
    db.close()
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const get = (flag: string) => args[args.indexOf(flag) + 1]
  const sqlite = get("--sqlite"), out = get("--out")
  if (!sqlite || !out) {
    console.error("usage: export-usage.ts --sqlite <db> --out <dir> [--since <iso>] [--overlap-days <n>]")
    process.exit(2)
  }
  console.log(JSON.stringify(exportUsageBuckets(
    sqlite,
    out,
    args.includes("--since") ? get("--since") : undefined,
    args.includes("--overlap-days") ? Number(get("--overlap-days")) : undefined,
  )))
}
