#!/usr/bin/env bun
/**
 * Batched usage export for DuckDB analytics (docs/DUCKDB-ANALYTICS.md).
 * Reads usage_buckets from the SQLite OLTP store in short read-only batches
 * and appends NDJSON partitions DuckDB can query with read_json(). Never in
 * the request/settlement path; run from cron/systemd timer or manually.
 *
 * Usage: bun scripts/analytics/export-usage.ts --sqlite <db> --out <dir> [--since <iso>]
 * Watermark: <out>/watermark.json { exportedThrough } — rows with
 * bucketStart > watermark are exported; re-runs are idempotent per partition
 * file name (bucket day + export timestamp is avoided: one file per day,
 * rewritten atomically from the full day slice).
 */
import { Database } from "bun:sqlite"
import { createHash } from "node:crypto"
import { mkdirSync, readFileSync, renameSync, writeFileSync, existsSync } from "node:fs"
import { join } from "node:path"

export type ExportResult = { rows: number; partitions: string[]; exportedThrough: string | null }

export function exportUsageBuckets(sqlitePath: string, outDir: string, since?: string): ExportResult {
  const db = new Database(sqlitePath, { readonly: true })
  try {
    mkdirSync(outDir, { recursive: true })
    const watermarkPath = join(outDir, "watermark.json")
    const watermark = since ?? (existsSync(watermarkPath)
      ? JSON.parse(readFileSync(watermarkPath, "utf8")).exportedThrough as string | null
      : null)
    const rows = db.query(
      `SELECT * FROM usage_buckets ${watermark ? "WHERE bucketStart > ?" : ""} ORDER BY bucketStart`,
    ).all(...(watermark ? [watermark] : [])) as Record<string, unknown>[]
    const byDay = new Map<string, Record<string, unknown>[]>()
    for (const row of rows) {
      const day = String(row.bucketStart).slice(0, 10)
      byDay.set(day, [...(byDay.get(day) ?? []), row])
    }
    const partitions: string[] = []
    for (const [day, dayRows] of byDay) {
      const name = `usage_buckets-${day}.ndjson`
      const body = dayRows.map(row => JSON.stringify(row)).join("\n") + "\n"
      const tmp = join(outDir, `.${name}.tmp`)
      writeFileSync(tmp, body)
      renameSync(tmp, join(outDir, name))
      partitions.push(name)
      writeFileSync(join(outDir, `${name}.sha256`), createHash("sha256").update(body).digest("hex") + "\n")
    }
    const exportedThrough = rows.length ? String(rows.at(-1)!.bucketStart) : watermark
    writeFileSync(watermarkPath, JSON.stringify({ exportedThrough, rows: rows.length, at: new Date().toISOString() }) + "\n")
    return { rows: rows.length, partitions, exportedThrough }
  } finally {
    db.close()
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2)
  const get = (flag: string) => args[args.indexOf(flag) + 1]
  const sqlite = get("--sqlite"), out = get("--out")
  if (!sqlite || !out) { console.error("usage: export-usage.ts --sqlite <db> --out <dir> [--since <iso>]"); process.exit(2) }
  console.log(JSON.stringify(exportUsageBuckets(sqlite, out, args.includes("--since") ? get("--since") : undefined)))
}
