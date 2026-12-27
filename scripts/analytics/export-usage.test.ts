import { Database } from "bun:sqlite"
import { expect, test } from "bun:test"
import { mkdtempSync, readFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { exportUsageBuckets } from "./export-usage"

test("exports usage buckets to NDJSON partitions with watermark", () => {
  const dir = mkdtempSync(join(tmpdir(), "rawroute-duck-"))
  const sqlite = join(dir, "fixture.sqlite")
  const db = new Database(sqlite)
  db.run(`CREATE TABLE usage_buckets (workspaceId TEXT, granularity TEXT, bucketStart TEXT, bucketEnd TEXT,
    gatewayKeyId TEXT, gatewayModelId TEXT, provenance TEXT, requests INTEGER, costMicros INTEGER)`)
  const insert = db.query("INSERT INTO usage_buckets VALUES (?,?,?,?,?,?,?,?,?)")
  insert.run("ws1", "hourly", "2026-12-27T01:00:00.000Z", "2026-12-27T02:00:00.000Z", "key1", "model/a", "runtime", 10, 500)
  insert.run("ws1", "hourly", "2026-12-27T02:00:00.000Z", "2026-12-27T03:00:00.000Z", "key1", "model/a", "runtime", 4, 200)
  insert.run("ws1", "daily", "2026-12-28T00:00:00.000Z", "2026-12-29T00:00:00.000Z", "key1", "model/a", "runtime", 14, 700)
  db.close()
  const out = join(dir, "out")
  const first = exportUsageBuckets(sqlite, out)
  expect(first.rows).toBe(3)
  expect(first.partitions).toEqual(["usage_buckets-2026-12-27.ndjson", "usage_buckets-2026-12-28.ndjson"])
  const lines = readFileSync(join(out, first.partitions[0]!), "utf8").trim().split("\n")
  expect(lines).toHaveLength(2)
  expect(JSON.parse(lines[0]!)).toMatchObject({ requests: 10, costMicros: 500 })
  // Watermark makes the second run a no-op.
  expect(exportUsageBuckets(sqlite, out).rows).toBe(0)
})
