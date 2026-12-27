import { Database } from "bun:sqlite"
import { expect, test } from "bun:test"
import { createHash } from "node:crypto"
import { mkdtempSync, readFileSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { exportUsageBuckets } from "./export-usage"

function fixture() {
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
  return { dir, sqlite, out: join(dir, "out") }
}

test("exports usage buckets to NDJSON partitions with watermark and sha256 sidecars", () => {
  const { sqlite, out } = fixture()
  const first = exportUsageBuckets(sqlite, out)
  expect(first.rows).toBe(3)
  expect(first.partitions).toEqual(["usage_buckets-2026-12-27.ndjson", "usage_buckets-2026-12-28.ndjson"])
  const body = readFileSync(join(out, first.partitions[0]!), "utf8")
  const lines = body.trim().split("\n")
  expect(lines).toHaveLength(2)
  expect(JSON.parse(lines[0]!)).toMatchObject({ requests: 10, costMicros: 500 })
  expect(readFileSync(join(out, `${first.partitions[0]}.sha256`), "utf8").trim())
    .toBe(createHash("sha256").update(body).digest("hex"))
  const watermark = JSON.parse(readFileSync(join(out, "watermark.json"), "utf8"))
  expect(watermark.exportedThrough).toBe("2026-12-28T00:00:00.000Z")
})

test("idempotent replay: re-run converges to byte-identical partitions", () => {
  const { sqlite, out } = fixture()
  const first = exportUsageBuckets(sqlite, out)
  const before = first.partitions.map((name) => readFileSync(join(out, name), "utf8"))
  const second = exportUsageBuckets(sqlite, out)
  const after = second.partitions.map((name) => readFileSync(join(out, name), "utf8"))
  expect(after).toEqual(before)
  expect(second.exportedThrough).toBe(first.exportedThrough)
})

test("bucket updated after export is corrected inside the overlap window", () => {
  const { sqlite, out } = fixture()
  exportUsageBuckets(sqlite, out)
  const db = new Database(sqlite)
  // Same bucketStart upserted later (mutable usage_buckets): old exporter
  // with bucketStart > watermark would have missed this forever.
  db.run("UPDATE usage_buckets SET requests = 99, costMicros = 9900 WHERE bucketStart = '2026-12-27T01:00:00.000Z'")
  db.close()
  exportUsageBuckets(sqlite, out)
  const lines = readFileSync(join(out, "usage_buckets-2026-12-27.ndjson"), "utf8").trim().split("\n")
  expect(lines).toHaveLength(2)
  expect(JSON.parse(lines[0]!)).toMatchObject({ requests: 99, costMicros: 9900 })
})

test("crash before watermark commit: replay from stale watermark recovers", () => {
  const { sqlite, out } = fixture()
  exportUsageBuckets(sqlite, out)
  // Simulate crash after partitions landed but before watermark advanced:
  // watermark still points at the first day, one partition is torn/garbage.
  writeFileSync(join(out, "watermark.json"), JSON.stringify({ exportedThrough: "2026-12-27T01:00:00.000Z" }) + "\n")
  writeFileSync(join(out, "usage_buckets-2026-12-28.ndjson"), "torn-partial-write")
  const replay = exportUsageBuckets(sqlite, out)
  expect(replay.exportedThrough).toBe("2026-12-28T00:00:00.000Z")
  const lines = readFileSync(join(out, "usage_buckets-2026-12-28.ndjson"), "utf8").trim().split("\n")
  expect(lines).toHaveLength(1)
  expect(JSON.parse(lines[0]!)).toMatchObject({ requests: 14, costMicros: 700 })
  // And the earlier day was not truncated by the replay (whole-day rewrite).
  expect(readFileSync(join(out, "usage_buckets-2026-12-27.ndjson"), "utf8").trim().split("\n")).toHaveLength(2)
})
